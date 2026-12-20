#![forbid(unsafe_code)]
mod client;
mod control;
mod datagram;
mod relay;
mod routes;
mod server;
mod settings;
use settings::{Config, Security};
use std::{
    error::Error,
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, Weak},
    task::Poll,
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::{sleep, timeout},
};
use wssmux_smux::{Config as MuxConfig, Role, Session, Stream, Version};
use wssmux_transport::{Deadline, Listener, RuntimeConfig, Scope, Stop, Supervisor, Tcp, runtime};
use wssmux_websocket::{self as ws, Kind, Route};
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
// Only musl Linux uses a different heap. Keep profiling on the same heap.
#[cfg(all(
    target_os = "linux",
    target_env = "musl",
    not(feature = "profile-alloc")
))]
#[global_allocator]
static HEAP: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(all(target_os = "linux", target_env = "musl", feature = "profile-alloc"))]
#[global_allocator]
static COUNTS: stats_alloc::StatsAlloc<mimalloc::MiMalloc> =
    stats_alloc::StatsAlloc::new(mimalloc::MiMalloc);
#[cfg(all(
    feature = "profile-alloc",
    not(all(target_os = "linux", target_env = "musl"))
))]
#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
enum Side<A, B> {
    First(A),
    Second(B),
}
async fn either<A: Future, B: Future>(a: A, b: B) -> Side<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(x) = a.as_mut().poll(cx) {
            return Poll::Ready(Side::First(x));
        }
        b.as_mut().poll(cx).map(Side::Second)
    })
    .await
}
fn owner() -> Supervisor {
    Supervisor::new(RuntimeConfig::new(1, 1).unwrap())
}
fn scope(stop: Stop, seconds: u64) -> Scope {
    Scope::new(stop, Deadline::after(Duration::from_secs(seconds)).unwrap())
}
async fn finish(tasks: &mut JoinSet<()>) {
    if timeout(Duration::from_secs(5), async {
        while let Some(done) = tasks.join_next().await {
            if let Err(err) = done {
                eprintln!("task error {err}")
            }
        }
    })
    .await
    .is_err()
    {
        eprintln!("shutdown grace elapsed");
        tasks.shutdown().await
    }
}
struct App {
    cfg: Config,
    halt: Supervisor,
    users: Arc<Semaphore>,
    grants: relay::Grants,
    backends: relay::Backends,
    #[cfg(feature = "diagnostics")]
    trace: bool,
    sessions: Mutex<Vec<Weak<Session>>>,
}
impl App {
    // Only the supervised parent consumes these control transitions.
    fn report_peer(&self, peer: Option<std::net::SocketAddr>) {
        use std::io::Write;
        if self.cfg.managed {
            let mut out = std::io::stdout().lock();
            let _ = match peer {
                Some(addr) => writeln!(out, "PEER {addr}"),
                None => writeln!(out, "DISCONNECTED"),
            };
        }
    }

    fn start(&self, up: ws::Upgraded, role: Role) -> Result<Arc<Session>> {
        let mut cfg = MuxConfig::new(up.info.version, self.cfg.secure());
        cfg.max_streams = self.cfg.max.max(self.cfg.per);
        if up.info.data_heartbeat_4s {
            cfg.keepalive = Some((Duration::from_secs(4), Duration::from_secs(12)));
        }
        cfg.frame = self.cfg.frame;
        cfg.receive = self.cfg.receive;
        cfg.stream = self.cfg.stream;
        cfg.policy = wssmux_smux::Policy::Short;
        let s = Arc::new(Session::start(up, role, cfg)?);
        let mut all = self.sessions.lock().unwrap();
        all.retain(|v| v.strong_count() > 0);
        all.push(Arc::downgrade(&s));
        Ok(s)
    }
    #[cfg(feature = "diagnostics")]
    fn details(&self) {
        let sessions = self.sessions.lock().unwrap();
        for (index, weak) in sessions.iter().enumerate() {
            let Some(s) = weak.upgrade() else { continue };
            let t = s.status();
            let c = t.counters;
            println!(
                "LINK {index} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {}",
                t.active,
                t.buffered,
                t.ready,
                t.payloads,
                c.payload_bytes,
                c.packets,
                c.peak_buffer,
                c.peak_ready,
                c.max_queue_ns,
                c.queued_ns,
                c.credit_ns,
                c.full_ns,
                c.busy_ns,
                c.lock_ns,
                c.wakes,
                c.turns,
                c.output_ns
            );
        }
        #[cfg(feature = "profile-alloc")]
        let live = {
            let m = COUNTS.stats();
            m.bytes_allocated.saturating_sub(m.bytes_deallocated)
        };
        #[cfg(not(feature = "profile-alloc"))]
        let live = 0usize;
        let [large, medium, step] = self.grants.used();
        if settings::value("STAGE12_DETAIL", "0") == "1" {
            println!("ENDLINK {large} {medium} {live} {step}");
        } else {
            println!("ENDLINK {large} {medium} {live}");
        }
    }
    fn stats(&self) {
        let mut sessions = 0;
        let mut streams = 0;
        let mut buffer = 0u64;
        let mut ready = 0;
        let mut slots = 0;
        #[cfg(feature = "diagnostics")]
        let mut counts = [0u64; 26];
        for s in self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
        {
            let t = s.status();
            if t.error.is_some() {
                continue;
            }
            sessions += 1;
            streams += t.active;
            buffer += t.buffered as u64;
            ready += t.ready;
            slots += t.payloads;
            #[cfg(feature = "diagnostics")]
            {
                let x = t.counters;
                counts[25] = counts[25].max(x.max_queue_ns);
                for (idx, v) in [
                    x.opened,
                    x.released,
                    x.waits,
                    x.turns,
                    x.wakes,
                    x.batches,
                    x.reused,
                    x.updates_in,
                    x.updates_out,
                    x.resets,
                    x.peak_ready as u64,
                    x.peak_buffer as u64,
                    x.locks,
                    x.lock_ns,
                    x.queued_ns,
                    x.output_ns,
                    x.busy_ns,
                    x.credit_ns,
                    x.full_ns,
                    x.packets,
                    x.small,
                    x.payload_bytes,
                    x.grows,
                    x.copy_ns,
                    x.build_ns,
                ]
                .iter()
                .enumerate()
                {
                    counts[idx] += v
                }
            }
        }
        let mut a = [0u64; 3];
        a[0] = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks() as u64;
        #[cfg(feature = "profile-alloc")]
        {
            let m = COUNTS.stats();
            a[1] = (m.allocations + m.reallocations) as u64;
            a[2] = m.bytes_allocated as u64;
        }
        #[cfg(not(feature = "diagnostics"))]
        let counts = [0u64; 25];
        println!(
            "STATUS {} {sessions} {streams} {buffer} {ready} {slots} {} {} {} {}",
            self.cfg.max - self.users.available_permits(),
            a[0],
            a[1],
            a[2],
            counts
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
}
async fn run(app: Arc<App>) -> Result<()> {
    if app.cfg.role == "probe" {
        client::dial(&app, "/probe", app.halt.token()).await?;
        println!("PROBE OK");
        return Ok(());
    }
    let (tx, mut rx) = mpsc::channel::<String>(2);
    if settings::value("ADMIN", "0") == "1" {
        std::thread::Builder::new()
            .name("admin".into())
            .spawn(move || {
                for line in std::io::stdin().lines().map_while(|r| r.ok()) {
                    let stop = line == "stop";
                    if tx.blocking_send(line).is_err() || stop {
                        return;
                    }
                }
            })?;
    } else {
        drop(tx)
    }
    let mut service = pin!(async {
        if app.cfg.role == "server" {
            server::serve(app.clone()).await
        } else {
            client::connect(app.clone()).await
        }
    });
    let outcome = loop {
        match either(&mut service, rx.recv()).await {
            Side::First(out) => break out,
            #[cfg(feature = "diagnostics")]
            Side::Second(Some(line)) if line == "detail" => app.details(),
            Side::Second(Some(line)) if line.starts_with("routes ") => {
                if let Some(routes) = &app.cfg.routes {
                    routes.lock().unwrap().update(&line)?;
                }
            }
            Side::Second(Some(line)) if line == "status" => app.stats(),
            Side::Second(Some(line)) if line == "drain" => {
                app.users.close();
                println!("DRAINING");
                let empty = async {
                    while app.users.available_permits() != app.cfg.max {
                        sleep(Duration::from_millis(10)).await
                    }
                };
                if let Side::First(out) =
                    either(&mut service, timeout(Duration::from_secs(5), empty)).await
                {
                    break out;
                }
                app.halt.request_stop();
                break service.await;
            }
            Side::Second(Some(line)) if line != "stop" => continue,
            Side::Second(None) if settings::value("ADMIN", "0") != "1" => break service.await,
            _ => {
                app.halt.request_stop();
                break service.await;
            }
        }
    };
    app.stats();
    outcome
}
fn main() -> Result<()> {
    let cfg = Config::parse()?;
    let rt = runtime(RuntimeConfig::new(cfg.workers, cfg.max)?)?;
    let app = Arc::new(App {
        grants: relay::Grants::new(),
        backends: relay::Backends::default(),
        #[cfg(feature = "diagnostics")]
        trace: settings::value("TRACE_CARRIERS", "0") == "1",
        users: Arc::new(Semaphore::new(cfg.max)),
        cfg,
        halt: owner(),
        sessions: Mutex::new(Vec::new()),
    });
    rt.block_on(run(app))
}
