#![forbid(unsafe_code)]
//! Ordered TCP and verified TLS. No background driver or application queue.
pub mod tls;
use std::{future::Future, io, net::SocketAddr};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::{TcpListener, TcpStream, tcp},
    runtime::{Builder, Runtime},
};
use tokio_rustls::TlsStream;
pub use wssmux_engine::{
    config::RuntimeConfig,
    runtime::{Deadline, Stop, Supervisor},
};

/// Stage 3's timer-only runtime stays useful for offline consumers.
pub fn runtime(cfg: RuntimeConfig) -> io::Result<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(cfg.workers())
        .thread_name("wssmux-net")
        .enable_io()
        .enable_time()
        .build()
}

/// A single operation budget can cover connect, handshake and multiple I/O steps.
/// Stop wins a tie. A completed step always reports its progress to the caller.
pub struct Scope {
    stop: Stop,
    limit: Deadline,
}
impl Scope {
    pub fn new(stop: Stop, limit: Deadline) -> Self {
        Self { stop, limit }
    }
    async fn run<T>(&mut self, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        if self.stop.requested() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if self.limit.remaining().is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.stop
            .until(self.limit.run(work))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::Interrupted))?
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }
}

pub struct Listener(TcpListener);
impl Listener {
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        TcpListener::bind(addr).await.map(Self)
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
    pub async fn accept(&self, ctx: &mut Scope) -> io::Result<Tcp> {
        Tcp::adopt(ctx.run(self.0.accept()).await?.0)
    }
}

/// A connected socket is consumed once, either as clear TCP or by a TLS handshake.
pub struct Tcp(TcpStream);
impl Tcp {
    pub async fn connect(addr: SocketAddr, ctx: &mut Scope) -> io::Result<Self> {
        Self::adopt(ctx.run(TcpStream::connect(addr)).await?)
    }
    pub fn adopt(socket: TcpStream) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        Ok(Self(socket))
    }
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
    /// Plain application sockets stay inside their relay task. Borrowing
    /// both halves avoids a per-connection Arc and an implicit shutdown
    /// syscall when abandoning a failed carrier. Normal EOF still seals TX.
    pub fn relay_halves(&mut self) -> (tcp::ReadHalf<'_>, tcp::WriteHalf<'_>) {
        self.0.split()
    }
    pub fn split(self) -> (Rx, Tx) {
        let (r, w) = self.0.into_split();
        (Rx(Input::Plain(r)), Tx::new(Output::Plain(w)))
    }
}

/// One operation touches at most one plaintext record's worth of caller storage.
pub const STEP: usize = 16 * 1024;
type Secure = TlsStream<TcpStream>;
fn split_secure(stream: Secure) -> (Rx, Tx) {
    let (r, w) = tokio::io::split(stream);
    (Rx(Input::Tls(r)), Tx::new(Output::Tls(w)))
}
enum Input {
    Plain(tcp::OwnedReadHalf),
    Tls(ReadHalf<Secure>),
}
enum Output {
    Plain(tcp::OwnedWriteHalf),
    Tls(WriteHalf<Secure>),
}
pub struct Rx(Input);
impl Rx {
    /// Larger plain application socket receives for the TCP forwarding path.
    /// The secure carrier retains its record-sized I/O discipline.
    pub async fn read_relay(&mut self, buf: &mut [u8], ctx: &mut Scope) -> io::Result<usize> {
        if buf.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        match &mut self.0 {
            Input::Plain(r) => ctx.run(r.read(buf)).await,
            Input::Tls(_) => self.read(buf, ctx).await,
        }
    }
    /// Returns zero only at EOF. TLS truncation is propagated as an error.
    pub async fn read(&mut self, buf: &mut [u8], ctx: &mut Scope) -> io::Result<usize> {
        if buf.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let n = buf.len().min(STEP);
        let buf = &mut buf[..n];
        match &mut self.0 {
            Input::Plain(r) => ctx.run(r.read(buf)).await,
            Input::Tls(r) => ctx.run(r.read(buf)).await,
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Closing,
    Closed,
    Failed,
}
pub struct Tx {
    inner: Output,
    state: State,
}
impl Tx {
    pub async fn write_relay(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.ensure_open()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let Output::Plain(w) = &mut self.inner else {
            return self.write(buf, ctx).await;
        };
        let result = ctx.run(w.write(buf)).await;
        self.checked(match result {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            x => x,
        })
    }
    /// One offer can cover multiple TLS records. The TLS output budget
    /// still applies. The caller must retry the exact unwritten suffix.
    pub async fn write_frame(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.write_bounded(buf, ctx, 131072).await
    }
    fn new(inner: Output) -> Self {
        Self {
            inner,
            state: State::Open,
        }
    }
    fn ensure_open(&self) -> io::Result<()> {
        if self.state != State::Open {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
    fn checked<T>(&mut self, r: io::Result<T>) -> io::Result<T> {
        if let Err(e) = &r
            && !matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::TimedOut
            )
        {
            self.state = State::Failed;
        }
        r
    }
    /// Advance the caller's slice by the reported count. Flush at a message boundary.
    /// On fatal error discard this connection. The peer may have received a prefix.
    pub async fn write(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.write_bounded(buf, ctx, STEP).await
    }
    async fn write_bounded(
        &mut self,
        buf: &[u8],
        ctx: &mut Scope,
        cap: usize,
    ) -> io::Result<usize> {
        self.ensure_open()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let buf = &buf[..buf.len().min(cap)];
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.write(buf)).await,
            Output::Tls(w) => ctx.run(w.write(buf)).await,
        };
        self.checked(match r {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            v => v,
        })
    }
    pub async fn flush(&mut self, ctx: &mut Scope) -> io::Result<()> {
        self.ensure_open()?;
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.flush()).await,
            Output::Tls(w) => ctx.run(w.flush()).await,
        };
        self.checked(r)
    }
    /// Seal admission before polling. A timed-out shutdown can be continued, never reopened.
    pub async fn finish(&mut self, ctx: &mut Scope) -> io::Result<()> {
        match self.state {
            State::Closed => return Ok(()),
            State::Failed => return Err(io::ErrorKind::BrokenPipe.into()),
            _ => self.state = State::Closing,
        }
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.shutdown()).await,
            Output::Tls(w) => ctx.run(w.shutdown()).await,
        };
        self.checked(r)?;
        self.state = State::Closed;
        Ok(())
    }
}
