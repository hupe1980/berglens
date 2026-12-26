//! Who may call this server from a browser: one check in front of every route.
//!
//! A page on another site can reach a server on the visitor's machine or network in two ways: by
//! pointing its own name at that address (DNS rebinding; the request's `Host` is then the page's
//! name) and by sending a cross-site request whose answer it cannot read but whose effect happens.
//! So a request must name this server in `Host`, and when a browser says which page sent it, that
//! page must be this server's own or configured. Health probes are exempt: they name whatever
//! address the prober uses, and say nothing about the lake.

use std::net::IpAddr;

use axum::extract::{Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::Problem;
use crate::config::ServerSettings;
use crate::error::{Error, Result};
use crate::trace::Correlation;

/// The names and origins this server answers to.
#[derive(Debug)]
pub(super) struct Guard {
    listen: IpAddr,
    /// Host names, lower case; with a port only when the setting named one.
    hosts: Vec<(String, Option<u16>)>,
    origins: Vec<url::Origin>,
}

/// `name`, `name:port`, `1.2.3.4`, `[::1]:80` or a bare `::1`: lower case, without brackets.
fn host_port(s: &str) -> Option<(String, Option<u16>)> {
    if let Ok(ip) = s.parse::<IpAddr>() {
        return Some((ip.to_string(), None));
    }
    let a: Authority = s.parse().ok()?;
    let host = a.host().trim_start_matches('[').trim_end_matches(']');
    let rest = &s[a.host().len()..];
    // What follows the host is a port that parsed, or nothing: no userinfo, no garbage.
    let port = a.port_u16();
    if host.is_empty() || (port.is_none() && !rest.is_empty()) || s.contains('@') {
        return None;
    }
    Some((host.to_ascii_lowercase(), port))
}

impl Guard {
    pub(super) fn new(s: &ServerSettings) -> Result<Self> {
        let mut hosts = Vec::new();
        for h in &s.allowed_hosts {
            hosts.push(host_port(h).filter(|(n, _)| !n.contains('*')).ok_or_else(|| {
                Error::Config(format!(
                    "server.allowed_hosts: {h:?} is not a host name or host:port, such as \"lens.example.com\""
                ))
            })?);
        }
        let mut origins = Vec::new();
        for o in &s.allowed_origins {
            let origin = url::Url::parse(o)
                .ok()
                .filter(|u| matches!(u.path(), "" | "/") && u.query().is_none())
                .map(|u| u.origin())
                .filter(|x| x.is_tuple());
            origins.push(origin.ok_or_else(|| {
                Error::Config(format!(
                    "server.allowed_origins: {o:?} is not an origin such as \"https://app.example.com\""
                ))
            })?);
        }
        if let Some(p) = &s.public_url {
            let bad = || {
                Error::Config(format!(
                    "server.public_url: {p:?} is not a URL such as \"https://lens.example.com\""
                ))
            };
            let u = url::Url::parse(p).map_err(|_| bad())?;
            let host = u.host_str().ok_or_else(bad)?;
            hosts.push((host.trim_matches(['[', ']']).to_string(), None));
            origins.push(u.origin());
        }
        Ok(Self {
            listen: s.listen.ip(),
            hosts,
            origins,
        })
    }

    /// Whether `name:port`, as the client wrote it, is this server.
    fn names_us(&self, name: &str, port: Option<u16>) -> bool {
        if name == "localhost" {
            return true;
        }
        if let Ok(ip) = name.parse::<IpAddr>() {
            // Listening on every address, each of them is the listen address. A rebound name
            // is never an address.
            if ip.is_loopback() || ip == self.listen || self.listen.is_unspecified() {
                return true;
            }
        }
        self.hosts
            .iter()
            .any(|(h, p)| h == name && (p.is_none() || *p == port))
    }

    /// Refuse a request that names another host, or that another site's page sent.
    fn check(&self, path: &str, headers: &HeaderMap) -> std::result::Result<(), Refusal> {
        let text = |k: header::HeaderName| headers.get(k).map(|v| v.to_str().unwrap_or("?"));
        let host = text(header::HOST).unwrap_or("");
        let us = host_port(host).filter(|(n, p)| self.names_us(n, *p));
        let Some((name, port)) = us else {
            return Err(Refusal::Host(host.to_string()));
        };
        if let Some(origin) = text(header::ORIGIN) {
            let from = url::Url::parse(origin).ok();
            let ours = from.is_some_and(|u| {
                let same = u.host_str().map(|h| h.trim_matches(['[', ']'])) == Some(name.as_str())
                    && u.port_or_known_default()
                        == port.or(if u.scheme() == "https" {
                            Some(443)
                        } else {
                            Some(80)
                        });
                same || self.origins.contains(&u.origin())
            });
            return if ours {
                Ok(())
            } else {
                Err(Refusal::Origin(origin.to_string()))
            };
        }
        // Without an Origin (an <img>, a plain GET) a browser still says where a request came
        // from. Following a link to the UI is fine: it is a public page.
        let ui = path == "/" || path == "/ui" || path.starts_with("/ui/");
        match headers.get("sec-fetch-site").map(|v| v.as_bytes()) {
            Some(b"cross-site" | b"same-site") if !ui => {
                Err(Refusal::Origin("a page on another site".into()))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, PartialEq)]
enum Refusal {
    Host(String),
    Origin(String),
}

/// The middleware.
pub(super) async fn guard(
    State(g): State<std::sync::Arc<Guard>>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    if matches!(path, "/healthz" | "/readyz") {
        return next.run(req).await;
    }
    let (kind, title, detail) = match g.check(path, req.headers()) {
        Ok(()) => return next.run(req).await,
        Err(Refusal::Host(h)) => (
            "host-refused",
            "Host not allowed",
            format!(
                "this server does not answer to the host {h:?}: add it to server.allowed_hosts \
                 (BERGLENS_ALLOWED_HOSTS), or set server.public_url (BERGLENS_PUBLIC_URL) to the \
                 address people use"
            ),
        ),
        Err(Refusal::Origin(o)) => (
            "origin-refused",
            "Origin not allowed",
            format!(
                "a browser sent this request from {o}, which is not this server: behind a proxy, \
                 set server.public_url (BERGLENS_PUBLIC_URL) to the address people use; for \
                 another site's page, add its origin to server.allowed_origins"
            ),
        ),
    };
    tracing::warn!("refused: {detail}");
    let corr = Correlation::new(None, None);
    Problem::refusal(StatusCode::FORBIDDEN, kind, title, detail, &corr).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guard(listen: &str, hosts: &[&str]) -> Guard {
        Guard::new(&ServerSettings {
            listen: listen.parse().unwrap(),
            allowed_hosts: hosts.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        })
        .unwrap()
    }

    fn host(g: &Guard, h: &str) -> bool {
        let mut m = HeaderMap::new();
        m.insert(header::HOST, h.parse().unwrap());
        g.check("/v1/query", &m).is_ok()
    }

    #[test]
    fn hosts_are_compared_whole() {
        let g = guard("10.0.0.5:7070", &["Lens.example.com", "berglens:7070"]);
        for ok in [
            "localhost",
            "LOCALHOST:7070",
            "127.0.0.1:1",
            "[::1]:7070",
            "10.0.0.5:7070",
            "lens.example.com",
            "lens.example.com:8443",
            "berglens:7070",
        ] {
            assert!(host(&g, ok), "{ok}");
        }
        for no in [
            "10.0.0.6:7070",
            "berglens",
            "berglens:80",
            "localhost.evil.example",
            "lens.example.com.evil",
            "x@localhost",
            "localhost:x",
            "",
        ] {
            assert!(!host(&g, no), "{no}");
        }
        let all = guard("0.0.0.0:7070", &[]);
        assert!(host(&all, "192.168.1.9:7070"));
        assert!(!host(&all, "evil.example:7070"));
        assert_eq!(
            g.check("/v1/query", &HeaderMap::new()),
            Err(Refusal::Host(String::new()))
        );
    }

    #[test]
    fn settings_that_could_never_match_are_refused() {
        for (hosts, origins, public) in [
            (vec!["https://lens.example.com".to_string()], vec![], None),
            (vec!["*.example.com".to_string()], vec![], None),
            (vec![], vec!["app.example.com".to_string()], None),
            (vec![], vec!["https://a.example/app".to_string()], None),
            (vec![], vec![], Some("lens".to_string())),
        ] {
            let s = ServerSettings {
                allowed_hosts: hosts,
                allowed_origins: origins,
                public_url: public,
                ..Default::default()
            };
            assert!(Guard::new(&s).is_err(), "{s:?}");
        }
    }
}
