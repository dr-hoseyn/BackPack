use super::*;
use std::net::SocketAddr;
use wssmux_transport::tls::Client;

#[derive(Clone)]
pub struct Route {
    pub id: usize,
    pub peer: SocketAddr,
    pub name: String,
    pub tls: Client,
}

pub struct Routes {
    control: Route,
    available: Vec<Route>,
    cursor: usize,
    spread: bool,
}

impl Routes {
    pub fn new(control: Route, line: &str) -> Result<Self> {
        let mut routes = Self {
            control,
            available: Vec::new(),
            cursor: 0,
            spread: false,
        };
        routes.update(line)?;
        Ok(routes)
    }

    // Only the private supervisor pipe supplies these authenticated pins.
    // Replace the complete table atomically, retaining established carriers.
    pub fn update(&mut self, line: &str) -> Result<()> {
        let mut fields = line.split_ascii_whitespace();
        if fields.next() != Some("routes") {
            return Err("invalid route update".into());
        }
        let spread = fields.next().ok_or("missing policy")?.parse::<bool>()?;
        let preferred = fields
            .next()
            .ok_or("missing preference")?
            .parse::<usize>()?;
        let mut next = vec![self.control.clone()];
        for entry in fields {
            let mut row = entry.split(',');
            let id = row.next().ok_or("missing index")?.parse()?;
            let peer = row.next().ok_or("missing address")?.parse()?;
            let name = String::from_utf8(decode(row.next().ok_or("missing name")?)?)?;
            let tls = Client::from_authenticated_probe(decode(row.next().ok_or("missing pin")?)?)?;
            next.push(Route {
                id,
                peer,
                name,
                tls,
            });
        }
        next.sort_by_key(|r| r.id);
        self.available = next;
        self.spread = spread;
        if !spread {
            self.cursor = self
                .available
                .iter()
                .position(|r| r.id == preferred)
                .unwrap_or_else(|| {
                    self.available
                        .iter()
                        .position(|r| r.id == self.control.id)
                        .unwrap()
                });
        }
        Ok(())
    }

    pub fn candidates(&mut self) -> Vec<Route> {
        let mut order = self.available.clone();
        let start = self.cursor % order.len();
        order.rotate_left(start);
        if self.spread {
            self.cursor = start + 1;
        }
        order
    }
}

fn decode(s: &str) -> Result<Vec<u8>> {
    if !s.is_ascii() || !s.len().is_multiple_of(2) || s.is_empty() {
        return Err("invalid route encoding".into());
    }
    (0..s.len())
        .step_by(2)
        .map(|i| Ok(u8::from_str_radix(&s[i..i + 2], 16)?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spread_prefer_and_withdraw() {
        let control = Route {
            id: 1,
            name: "primary.example".into(),
            peer: "127.0.0.1:443".parse().unwrap(),
            tls: Client::from_authenticated_probe(vec![1]).unwrap(),
        };
        let row = "0,127.0.0.1:444,616263,02";
        let mut routes = Routes::new(control, &format!("routes true 1 {row}")).unwrap();
        assert_eq!(routes.candidates()[0].name, "abc");
        assert_eq!(routes.candidates()[0].id, 1);
        assert_eq!(routes.candidates()[0].id, 0);
        routes.update(&format!("routes false 0 {row}")).unwrap();
        for _ in 0..3 {
            let peers = routes.candidates();
            assert_eq!(peers[0].peer.port(), 444);
            assert_eq!(peers[1].id, 1);
        }
        assert!(
            routes
                .update("routes false 1 0,127.0.0.1:444,61,xx")
                .is_err()
        );
        assert_eq!(routes.candidates()[0].id, 0);
        routes.update("routes false 0").unwrap();
        assert_eq!(routes.candidates().len(), 1);
        assert_eq!(routes.candidates()[0].id, 1);
    }
}
