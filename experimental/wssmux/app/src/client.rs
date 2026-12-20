use super::*;
use ring::rand::{SecureRandom, SystemRandom};
pub async fn dial(app: &App, path: &str, stop: Stop) -> Result<ws::Upgraded> {
    if path.starts_with("/tunnel")
        && let Some(routes) = &app.cfg.routes
    {
        let candidates = routes.lock().unwrap().candidates();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(app.cfg.dial);
        let mut remaining = candidates.len();
        for route in candidates.iter() {
            if stop.requested() {
                return Err("stopped".into());
            }
            let budget =
                deadline.saturating_duration_since(tokio::time::Instant::now()) / remaining as u32;
            let security = Security::Dial(route.tls.clone());
            if let Ok(Ok(up)) = timeout(
                budget,
                dial_peer(app, path, stop.clone(), route.peer, &route.name, &security),
            )
            .await
            {
                return Ok(up);
            }
            remaining -= 1;
        }
        return Err("no available WSSMux route".into());
    }
    dial_peer(
        app,
        path,
        stop,
        app.cfg.hub,
        &app.cfg.name,
        &app.cfg.security,
    )
    .await
}

async fn dial_peer(
    app: &App,
    path: &str,
    stop: Stop,
    hub: std::net::SocketAddr,
    server_name: &str,
    security: &Security,
) -> Result<ws::Upgraded> {
    let mut ctx = scope(stop, app.cfg.dial);
    #[cfg(feature = "diagnostics")]
    let started = std::time::Instant::now();
    let tcp = Tcp::connect(hub, &mut ctx).await?;
    #[cfg(feature = "diagnostics")]
    let connected = started.elapsed();
    let link = match security {
        Security::Plain => ws::Link::plain(tcp),
        Security::Dial(tls) => {
            let name = server_name.to_owned().try_into()?;
            ws::Link::secure(tls.connect(tcp, name, &mut ctx).await?, app.cfg.bound)?
        }
        _ => unreachable!(),
    };
    #[cfg(feature = "diagnostics")]
    let secured = started.elapsed();
    if app.cfg.raw && path.starts_with("/tunnel") {
        return Ok(ws::connect_legacy(
            link,
            server_name,
            path,
            &app.cfg.token,
            app.cfg.opts,
            &mut ctx,
        )
        .await?);
    }
    let upgraded = ws::connect(
        link,
        server_name,
        path,
        &app.cfg.token,
        app.cfg.opts,
        &mut ctx,
    )
    .await?;
    #[cfg(feature = "diagnostics")]
    if app.trace {
        println!(
            "HANDSHAKE {} {} {} {}",
            u8::from(path == "/channel"),
            connected.as_nanos(),
            secured.as_nanos(),
            started.elapsed().as_nanos()
        );
    }
    Ok(upgraded)
}
async fn data(app: Arc<App>, mut stop: Stop) -> Result<()> {
    let mut suffix = [0; 12];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| "entropy unavailable")?;
    let name = suffix
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect::<String>();
    let up = dial(&app, &format!("/tunnel/{name}"), stop.clone()).await?;
    #[cfg(feature = "diagnostics")]
    let init = std::time::Instant::now();
    let sess = app.start(up, Role::Server)?;
    #[cfg(feature = "diagnostics")]
    if app.trace {
        println!("SESSION {}", init.elapsed().as_nanos());
    }
    let mut tasks = JoinSet::new();
    let group = owner();
    loop {
        let accepted = if tasks.is_empty() {
            stop.until(sess.accept()).await
        } else {
            match stop.until(either(tasks.join_next(), sess.accept())).await {
                Ok(Side::First(done)) => {
                    if let Some(Err(e)) = done {
                        eprintln!("relay panic {e}")
                    };
                    continue;
                }
                Ok(Side::Second(r)) => Ok(r),
                Err(_) => break,
            }
        };
        let Ok(Ok(stream)) = accepted else { break };
        let Ok(permit) = app.users.clone().try_acquire_owned() else {
            stream.reset();
            continue;
        };
        let app = app.clone();
        let mut alive = group.token();
        tasks.spawn(async move {
            let _lease = permit;
            let token = alive.clone();
            let result = alive
                .until(async { relay::backend(&app, &stream, token).await })
                .await;
            if let Ok(Err(_e)) = result {
                #[cfg(feature = "diagnostics")]
                eprintln!("backend ended {_e}");
            }
        });
    }
    group.request_stop();
    sess.shutdown().await?;
    finish(&mut tasks).await;
    Ok(())
}
async fn generation(app: Arc<App>) -> Result<()> {
    let up = dial(&app, "/channel", app.halt.token()).await?;
    let peer = control::Peer::Server {
        heartbeat_3s: up.info.heartbeat_3s,
    };
    let socket = up.framed()?;
    app.report_peer(Some(app.cfg.hub));
    let (demand, mut rx) = mpsc::channel(app.cfg.sessions);
    let mut tasks = JoinSet::new();
    let epoch = owner();
    let pool = async {
        let mut goal = app.cfg.floor;
        loop {
            while tasks.len() < goal {
                let (app, stop) = (app.clone(), epoch.token());
                tasks.spawn(async move {
                    let when = tokio::time::Instant::now();
                    if let Err(_e) = data(app, stop.clone()).await {
                        #[cfg(feature = "diagnostics")]
                        eprintln!("carrier ended {_e}");
                    }
                    let _ = stop
                        .clone()
                        .until(tokio::time::sleep_until(when + Duration::from_millis(250)))
                        .await;
                });
            }
            match either(tasks.join_next(), rx.recv()).await {
                Side::First(done) => {
                    if let Some(Err(e)) = done {
                        eprintln!("carrier panic {e}")
                    }
                    goal = app.cfg.floor.max(tasks.len())
                }
                Side::Second(Some(())) => goal = (goal + 1).min(app.cfg.sessions),
                Side::Second(None) => break,
            }
        }
    };
    let work = control::channel(&app, socket, &epoch, peer, mpsc::channel(1).1, demand);
    let result = match either(work, pool).await {
        Side::First(r) => r,
        _ => Ok(()),
    };
    app.report_peer(None);
    epoch.request_stop();
    finish(&mut tasks).await;
    // A Go hub can shut down without a WebSocket close frame. Only
    // classify disconnects here, after the control handshake succeeded.
    if app.cfg.managed
        && let Err(err) = &result
        && let Some(ws_err) = err.downcast_ref::<ws::Error>()
        && peer_disconnected(ws_err)
    {
        if !app.halt.token().requested() {
            eprintln!("WSSMux control connection closed; reconnecting");
        }
        return Ok(());
    }
    result
}

fn peer_disconnected(err: &ws::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
    match err {
        ws::Error::Closed | ws::Error::Truncated => true,
        ws::Error::Io(e) => matches!(e.kind(), BrokenPipe | ConnectionReset | UnexpectedEof),
        _ => false,
    }
}
pub async fn connect(app: Arc<App>) -> Result<()> {
    let mut stop = app.halt.token();
    while !stop.requested() {
        let result = generation(app.clone()).await;
        // A managed restart refreshes DNS and the peer pin. Signal failure
        // without exposing peer-provided data in supervisor logs.
        if app.cfg.managed {
            if stop.requested() {
                return Ok(());
            }
            return result.map_err(|_| "WSSMux control connection failed".into());
        }
        #[cfg(feature = "diagnostics")]
        if let Err(e) = result {
            eprintln!("control ended {e}");
        }
        let _ = stop.until(sleep(Duration::from_millis(400))).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    #[test]
    fn only_transport_disconnects_resume_normally() {
        assert!(peer_disconnected(&ws::Error::Truncated));
        assert!(peer_disconnected(&ws::Error::Io(
            ErrorKind::UnexpectedEof.into()
        )));
        assert!(!peer_disconnected(&ws::Error::Io(
            ErrorKind::TimedOut.into()
        )));
        assert!(!peer_disconnected(&ws::Error::Protocol(1002)));
        assert!(!peer_disconnected(&ws::Error::Authentication));
    }
}
