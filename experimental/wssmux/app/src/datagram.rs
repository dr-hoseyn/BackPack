//! Backend for Go servers forwarding datagrams on a WSSMux stream.
use super::*;
use tokio::net::UdpSocket;

const IDLE: Duration = Duration::from_secs(60);
const MAX: usize = u16::MAX as usize;

pub async fn relay(stream: &Stream, target: &str, dial: u64) -> Result<()> {
    // As in the Go client, a UDP flow uses only the first backend.
    let first = target
        .split('|')
        .map(str::trim)
        .find(|v| !v.is_empty())
        .ok_or("missing UDP backend")?;
    let addr = match first.parse::<u16>() {
        Ok(port) => format!("127.0.0.1:{port}"),
        Err(_) => first.to_owned(),
    };
    let socket = timeout(Duration::from_secs(dial), async {
        let dst = tokio::net::lookup_host(&addr)
            .await?
            .next()
            .ok_or("invalid UDP destination")?;
        let socket = UdpSocket::bind(if dst.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
        socket.connect(dst).await?;
        Result::Ok(socket)
    })
    .await??;
    let active = Mutex::new(tokio::time::Instant::now());
    let send = async {
        let mut size = [0; 2];
        let mut payload = Vec::new();
        while active.lock().unwrap().elapsed() < IDLE {
            relay::exact(stream, &mut size).await?;
            payload.resize(u16::from_be_bytes(size) as usize, 0);
            relay::exact(stream, &mut payload).await?;
            socket.send(&payload).await?;
            *active.lock().unwrap() = tokio::time::Instant::now();
            if payload.capacity() > 2048 {
                payload = Vec::new();
            }
        }
        Result::Ok(())
    };
    let receive = async {
        let mut frame = vec![0; MAX + 2];
        while active.lock().unwrap().elapsed() < IDLE {
            let n = socket.recv(&mut frame[2..]).await?;
            frame[..2].copy_from_slice(&(n as u16).to_be_bytes());
            timeout(IDLE, stream.write_all(&frame[..n + 2])).await??;
            *active.lock().unwrap() = tokio::time::Instant::now();
        }
        Result::Ok(())
    };
    let idle = async {
        loop {
            let until = *active.lock().unwrap() + IDLE;
            tokio::time::sleep_until(until).await;
            if active.lock().unwrap().elapsed() >= IDLE {
                break;
            }
        }
    };
    match either(either(send, receive), idle).await {
        Side::First(Side::First(r) | Side::Second(r)) => r,
        Side::Second(()) => Ok(()),
    }
}
