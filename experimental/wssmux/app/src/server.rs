use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tokio::{sync::Notify, time::Instant};

struct Epoch {
    end: Supervisor,
    ask: mpsc::Sender<()>,
    capacity: Arc<Semaphore>,
}
struct Carrier {
    session: Arc<Session>,
    epoch: Arc<Epoch>,
    assigned: AtomicUsize,
}
#[derive(Default)]
struct State {
    current: Option<Arc<Epoch>>,
    entries: Vec<Arc<Carrier>>,
}
#[derive(Default)]
struct Pool {
    state: Mutex<State>,
    changed: Notify,
}
struct Assignment<'a> {
    pool: &'a Pool,
    link: Arc<Carrier>,
}
impl Drop for Assignment<'_> {
    fn drop(&mut self) {
        self.link.assigned.fetch_sub(1, Relaxed);
        self.pool.changed.notify_waiters()
    }
}
impl Pool {
    fn owns(&self, epoch: &Arc<Epoch>) -> bool {
        self.state
            .lock()
            .unwrap()
            .current
            .as_ref()
            .is_some_and(|v| Arc::ptr_eq(v, epoch))
    }
    async fn acquire(&self, per: usize) -> Assignment<'_> {
        let mut asked = false;
        loop {
            let wake = self.changed.notified();
            {
                let state = self.state.lock().unwrap();
                if let Some(epoch) = &state.current {
                    if let Some(link) = state
                        .entries
                        .iter()
                        .filter(|c| Arc::ptr_eq(&c.epoch, epoch) && c.assigned.load(Relaxed) < per)
                        .min_by_key(|c| c.assigned.load(Relaxed))
                    {
                        link.assigned.fetch_add(1, Relaxed);
                        return Assignment {
                            pool: self,
                            link: link.clone(),
                        };
                    }
                    if !asked {
                        let _ = epoch.ask.try_send(());
                        asked = true
                    }
                }
            }
            if timeout(Duration::from_millis(250), wake).await.is_err() {
                asked = false
            }
        }
    }
}
async fn incoming(app: &App, pool: &Pool, tcp: Tcp) -> Result<()> {
    let mut ctx = scope(app.halt.token(), 15);
    let link = match &app.cfg.security {
        Security::Listen(tls) => ws::Link::secure(tls.accept(tcp, &mut ctx).await?, app.cfg.bound)?,
        Security::Plain => ws::Link::plain(tcp),
        _ => unreachable!(),
    };
    let mut candidate = None;
    let pending = ws::accept_if(link, &app.cfg.token, app.cfg.opts, &mut ctx, |info| {
        if info.route != Route::Data {
            return true;
        }
        candidate = pool.state.lock().unwrap().current.clone();
        candidate.is_some()
    })
    .await?;
    match pending.info().route {
        Route::Probe => Ok(()),
        Route::Control => {
            let heartbeat_3s = pending.info().heartbeat_3s;
            let socket = pending.admit(true, &mut ctx).await?.framed()?;
            let (ask, rx) = mpsc::channel(1);
            let epoch = Arc::new(Epoch {
                end: owner(),
                ask,
                capacity: Arc::new(Semaphore::new(app.cfg.sessions)),
            });
            if let Some(old) = pool.state.lock().unwrap().current.replace(epoch.clone()) {
                old.end.request_stop()
            }
            pool.changed.notify_waiters();
            let result = control::channel(
                app,
                socket,
                &epoch.end,
                control::Peer::Client { heartbeat_3s },
                rx,
                mpsc::channel(1).0,
            )
            .await;
            epoch.end.request_stop();
            let mut state = pool.state.lock().unwrap();
            if state
                .current
                .as_ref()
                .is_some_and(|v| Arc::ptr_eq(v, &epoch))
            {
                state.current = None
            }
            pool.changed.notify_waiters();
            result
        }
        Route::Data => {
            let epoch = candidate.ok_or("no control")?;
            if !pool.owns(&epoch) {
                return Err("stale admission".into());
            }
            let Ok(_permit) = epoch.capacity.clone().try_acquire_owned() else {
                let _ = pending.admit(false, &mut ctx).await;
                return Err("capacity".into());
            };
            let ready = pending.admit(true, &mut ctx).await?;
            let carrier = Arc::new(Carrier {
                session: app.start(ready, Role::Client)?,
                epoch: epoch.clone(),
                assigned: AtomicUsize::new(0),
            });
            {
                let mut s = pool.state.lock().unwrap();
                if !s.current.as_ref().is_some_and(|v| Arc::ptr_eq(v, &epoch)) {
                    return Err("stale epoch".into());
                }
                s.entries.push(carrier.clone())
            }
            pool.changed.notify_waiters();
            // The physical server opens every stream. A reverse SYN retires this carrier.
            let _ = app
                .halt
                .token()
                .until(epoch.end.token().until(carrier.session.accept()))
                .await;
            pool.state
                .lock()
                .unwrap()
                .entries
                .retain(|c| !Arc::ptr_eq(c, &carrier));
            pool.changed.notify_waiters();
            carrier.session.shutdown().await?;
            Ok(())
        }
    }
}
async fn forward(app: &App, pool: &Pool, tcp: Tcp, target: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let (assignment, stream) = tokio::time::timeout_at(deadline, async {
        loop {
            let a = pool.acquire(app.cfg.per).await;
            if let Ok(st) = a.link.session.open().await {
                if !pool.owns(&a.link.epoch) {
                    continue;
                }
                // Never replay an uncertain target or user bytes.
                relay::prelude(&st, &tcp, target, app.cfg.proxy).await?;
                return Result::Ok((a, st));
            }
            drop(a);
            sleep(Duration::from_millis(5)).await
        }
    })
    .await??;
    #[cfg(feature = "diagnostics")]
    if app.trace {
        let id = app
            .sessions
            .lock()
            .unwrap()
            .iter()
            .position(|v| v.as_ptr() == Arc::as_ptr(&assignment.link.session));
        if let (Ok(addr), Some(id)) = (tcp.peer_addr(), id) {
            println!("ASSIGN {} {id}", addr.port());
        }
    }
    let mut stop = assignment.link.epoch.end.token();
    stop.until(relay::bridge(tcp, &stream, stop.clone(), app))
        .await??;
    Ok(())
}
async fn listen(app: Arc<App>, pool: Arc<Pool>, listener: Listener, target: Option<Arc<str>>) {
    let mut tasks = JoinSet::new();
    let pending = Arc::new(Semaphore::new(app.cfg.sessions + 64));
    let halt = app.halt.token();
    loop {
        let mut ctx = scope(app.halt.token(), 31536000);
        let socket = if tasks.is_empty() {
            listener.accept(&mut ctx).await
        } else {
            match either(tasks.join_next(), listener.accept(&mut ctx)).await {
                Side::First(done) => {
                    if let Some(Err(e)) = done {
                        eprintln!("task error {e}")
                    };
                    continue;
                }
                Side::Second(v) => v,
            }
        };
        let Ok(tcp) = socket else {
            if halt.requested() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
            continue;
        };
        let resource = if target.is_some() {
            app.users.clone()
        } else {
            pending.clone()
        };
        let Ok(permit) = resource.try_acquire_owned() else {
            continue;
        };
        let (cfg, pool, dest) = (app.clone(), pool.clone(), target.clone());
        tasks.spawn(async move {
            let _lease = permit;
            let response = if let Some(addr) = dest {
                cfg.halt
                    .token()
                    .until(forward(&cfg, &pool, tcp, &addr))
                    .await
                    .unwrap_or(Ok(()))
            } else {
                // Do not embed the entire handshake state in every forwarded user.
                Box::pin(incoming(&cfg, &pool, tcp)).await
            };
            if let Err(_e) = response {
                #[cfg(feature = "diagnostics")]
                eprintln!("connection ended {_e}");
            }
        });
        if halt.requested() {
            break;
        }
    }
    finish(&mut tasks).await
}
pub async fn serve(app: Arc<App>) -> Result<()> {
    let mut sockets = vec![(Listener::bind(app.cfg.hub).await?, None)];
    for (addr, target) in &app.cfg.maps {
        sockets.push((
            Listener::bind(*addr).await?,
            Some(Arc::<str>::from(target.as_str())),
        ))
    }
    let pool = Arc::new(Pool::default());
    let mut tasks = JoinSet::new();
    for (socket, target) in sockets {
        tasks.spawn(listen(app.clone(), pool.clone(), socket, target));
    }
    println!("LISTEN");
    app.halt.token().cancelled().await;
    finish(&mut tasks).await;
    Ok(())
}
