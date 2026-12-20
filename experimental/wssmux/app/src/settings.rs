use super::*;
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{env, fs, net::SocketAddr};
use wssmux_transport::tls::{Client, Server, Versions};

pub fn value(name: &str, default: &str) -> String {
    env::var(format!("W7_{name}")).unwrap_or_else(|_| default.into())
}
fn required(name: &str) -> Result<String> {
    let s = value(name, "");
    if s.trim().is_empty() {
        return Err(format!("missing W7_{name}").into());
    }
    Ok(s)
}
fn number(name: &str, default: usize, max: usize) -> Result<usize> {
    let v = value(name, &default.to_string()).parse::<usize>()?;
    if v > max {
        return Err(format!("W7_{name} too large").into());
    }
    Ok(v)
}
fn certs(name: &str) -> Result<Vec<CertificateDer<'static>>> {
    let b = fs::read(required(name)?)?;
    if b.starts_with(b"-----") {
        Ok(CertificateDer::pem_slice_iter(&b).collect::<std::result::Result<_, _>>()?)
    } else {
        Ok(vec![CertificateDer::from(b)])
    }
}
// Managed workers read private material from their supervisor before the
// admin reader starts. Never accept passwords or generated keys in argv.
fn field(input: &mut impl std::io::Read, max: usize) -> Result<Vec<u8>> {
    let mut size = [0; 4];
    input.read_exact(&mut size)?;
    let len = u32::from_be_bytes(size) as usize;
    if len == 0 || len > max {
        return Err("invalid supervisor field length".into());
    }
    let mut data = vec![0; len];
    input.read_exact(&mut data)?;
    Ok(data)
}
pub enum Security {
    Plain,
    Listen(Server),
    Dial(Client),
}
pub struct Config {
    pub hub: SocketAddr,
    pub routes: Option<Mutex<routes::Routes>>,
    pub role: String,
    pub name: String,
    pub token: String,
    pub security: Security,
    pub bound: bool,
    pub raw: bool,
    pub opts: ws::Options,
    pub maps: Vec<(SocketAddr, String)>,
    pub allowed: Option<Vec<String>>,
    pub managed: bool,
    pub frame: u16,
    pub receive: u32,
    pub stream: u32,
    pub dial: u64,
    pub max: usize,
    pub sessions: usize,
    pub per: usize,
    pub floor: usize,
    pub half: Duration,
    pub proxy: bool,
    pub workers: usize,
}
impl Config {
    pub fn parse() -> Result<Self> {
        let role = env::args()
            .nth(1)
            .ok_or("usage: wssmux server|client|probe")?;
        if !matches!(role.as_str(), "server" | "client" | "probe") {
            return Err("invalid role".into());
        }
        let server = role == "server";
        let hub: SocketAddr = required("HUB")?.parse()?;
        let managed = env::args().nth(2).as_deref() == Some("--supervised");
        let mut input = std::io::stdin().lock();
        let token = if managed {
            String::from_utf8(field(&mut input, 4096)?)?
        } else {
            required("TOKEN")?
        };
        if token.len() > 4096 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid token".into());
        }
        let version = match value("VERSION", "auto").as_str() {
            "1" => Some(Version::V1),
            "2" => Some(Version::V2),
            "auto" => None,
            _ => return Err("bad mux version".into()),
        };
        let tls = match value("TLS", "both").as_str() {
            "12" => Versions::V12,
            "13" => Versions::V13,
            "both" => Versions::Both,
            _ => return Err("bad TLS version".into()),
        };
        let (secure, bound) = match value("MODE", "wss").as_str() {
            "wss" => (true, true),
            "simple" => (true, false),
            "ws" => (false, false),
            _ => return Err("bad mode".into()),
        };
        if managed && (!secure || value("ADMIN", "0") != "1") {
            return Err("supervised mode requires WSS and an admin pipe".into());
        }
        let security = if managed && server && value("CERT", "").is_empty() {
            let cert = CertificateDer::from(field(&mut input, 65536)?);
            let key = PrivateKeyDer::try_from(field(&mut input, 65536)?)?;
            Security::Listen(Server::new(vec![cert], key, tls, false)?)
        } else if managed && !server && bound && value("CA", "").is_empty() {
            Security::Dial(Client::from_authenticated_probe(field(
                &mut input,
                1024 * 1024,
            )?)?)
        } else if !secure {
            Security::Plain
        } else if server {
            let b = fs::read(required("KEY")?)?;
            let key = if b.starts_with(b"-----") {
                PrivateKeyDer::from_pem_slice(&b)?
            } else {
                PrivateKeyDer::try_from(b)?
            };
            Security::Listen(Server::new(certs("CERT")?, key, tls, false)?)
        } else {
            let mut store = RootCertStore::empty();
            for ca in certs("CA")? {
                store.add(ca)?
            }
            Security::Dial(Client::new(store, tls, false)?)
        };
        let sessions = number("SESSIONS", 4, 1024)?;
        let floor = number("POOL", 1, sessions)?;
        let max = number("LIMIT", 4096, 65536)?;
        let per = number("PER", 4096, 65536)?;
        let workers = number("WORKERS", 2, 128)?;
        if floor == 0 || max == 0 || per == 0 || workers == 0 {
            return Err("limits must be positive".into());
        }
        let mut maps = Vec::new();
        if server {
            for rule in required("MAP")?.split(';') {
                let (addr, target) = rule
                    .split_once('=')
                    .ok_or("mapping must be listener=target")?;
                if target.is_empty()
                    || target.len() > 65535
                    || maps.len() >= 256
                    || target.contains("://")
                {
                    return Err("invalid mapping".into());
                }
                maps.push((addr.parse()?, target.into()))
            }
        }
        // BackPack reverse TCP gets the target from its authenticated server.
        // Standalone clients always require the explicit exact-match list.
        let allowed = if role == "client" && !managed {
            Some(required("ALLOW")?.split(';').map(String::from).collect())
        } else {
            None
        };
        let opts = ws::Options {
            version,
            floor: Some(floor as u32),
            idle: secure,
            admission: secure,
            heartbeat_3s: managed && secure,
            data_heartbeat_4s: managed && secure,
            stream_reset: managed && secure,
            allow_raw: true,
            ..Default::default()
        };
        let name = value("NAME", &hub.ip().to_string());
        let routes = match (&security, env::var("W7_ROUTING")) {
            (Security::Dial(tls), Ok(index)) if managed => {
                let control = routes::Route {
                    id: index.parse()?,
                    peer: hub,
                    name: name.clone(),
                    tls: tls.clone(),
                };
                let line = String::from_utf8(field(&mut input, 16 * 1024 * 1024)?)?;
                Some(Mutex::new(routes::Routes::new(control, &line)?))
            }
            _ => None,
        };
        Ok(Self {
            role,
            hub,
            name,
            routes,
            token,
            security,
            bound,
            raw: number("RAW", 0, 1)? == 1,
            opts,
            maps,
            allowed,
            managed,
            frame: MuxConfig::frame_size(number("FRAME", 32768, 65536)? as u32, secure)?,
            receive: number("RECV", 32 << 20, i32::MAX as usize)? as u32,
            stream: number("STREAM", 16 << 20, i32::MAX as usize)? as u32,
            dial: number("DIAL", 10, 86400)? as u64,
            max,
            sessions,
            per,
            floor,
            half: Duration::from_secs(number("HALF", 0, 86400)? as u64),
            proxy: number("PROXY", 0, 1)? == 1,
            workers,
        })
    }
    pub fn secure(&self) -> bool {
        !matches!(self.security, Security::Plain)
    }
}
