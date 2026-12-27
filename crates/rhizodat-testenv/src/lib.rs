//! Test support shared by the crates' integration tests: the DSNs of the
//! compose services (`compose.yaml`, listed in `.env.test`).
//!
//! A test asks for a service with [`dsn`]; `None` means "skip". A skip is
//! loud: it says why, and under CI (`CI` set) or with
//! `RHIZODAT_REQUIRE_SERVICES` set it is a failure instead, so a missing
//! service can never pass a run as green.

use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

/// The DSN in the environment variable `var`, else the line `var=...` of the
/// workspace's `.env.test` when its host answers; `None` (skip) otherwise.
///
/// # Panics
///
/// When the service is missing and skips are not allowed (`CI` or
/// `RHIZODAT_REQUIRE_SERVICES` set).
#[must_use]
pub fn dsn(var: &str) -> Option<String> {
    if let Ok(dsn) = std::env::var(var) {
        return Some(dsn);
    }
    let env_test = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env.test");
    let from_file = std::fs::read_to_string(&env_test)
        .ok()
        .and_then(|text| line(&text, var));
    let why = match from_file {
        None => format!("{var} is not set and not in {}", env_test.display()),
        Some(dsn) => match address(&dsn) {
            // no host:port to probe: let the test connect and say what fails
            None => return Some(dsn),
            Some(addr) if answers(&addr) => return Some(dsn),
            Some(addr) => format!("{var} from .env.test: nothing answers on {addr}"),
        },
    };
    let required = ["CI", "RHIZODAT_REQUIRE_SERVICES"]
        .iter()
        .any(|v| std::env::var_os(v).is_some());
    assert!(!required, "required test service missing: {why}");
    eprintln!("skipped: {why} (docker compose up -d --wait)");
    None
}

/// The value of `var=` in an env file (comments skipped).
fn line(text: &str, var: &str) -> Option<String> {
    text.lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .find_map(|l| l.strip_prefix(var)?.strip_prefix('='))
        .map(str::to_owned)
}

/// `host:port` of a URL-shaped DSN (`scheme://user:pw@host:port/...`).
fn address(dsn: &str) -> Option<String> {
    let rest = dsn.split_once("://")?.1;
    let authority = rest.split(['/', '?']).next()?;
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let (host, port) = host_port.rsplit_once(':')?;
    let port: u16 = port.parse().ok()?;
    (!host.is_empty()).then(|| format!("{host}:{port}"))
}

fn answers(addr: &str) -> bool {
    addr.to_socket_addrs()
        .ok()
        .and_then(|mut a| a.next())
        .is_some_and(|a| TcpStream::connect_timeout(&a, Duration::from_millis(500)).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_of_an_env_file() {
        let text = "# A=commented\nA=one\nAB=two\n";
        assert_eq!(line(text, "A").as_deref(), Some("one"));
        assert_eq!(line(text, "AB").as_deref(), Some("two"));
        assert_eq!(line(text, "B"), None);
    }

    #[test]
    fn addresses_of_dsns() {
        for (dsn, addr) in [
            (
                "postgresql://postgres:pw@127.0.0.1:55440/rhizodat",
                Some("127.0.0.1:55440"),
            ),
            ("drevo+bolt://u:p@127.0.0.1:57687", Some("127.0.0.1:57687")),
            (
                "iceberg+rest://127.0.0.1:58181/?s3.endpoint=http://x:9000",
                Some("127.0.0.1:58181"),
            ),
            (
                "clickhouse://u:p@localhost:58123/db",
                Some("localhost:58123"),
            ),
            ("postgresql://u@db/app", None),
            ("drevo+mem://", None),
            ("not a dsn", None),
        ] {
            assert_eq!(address(dsn).as_deref(), addr, "{dsn}");
        }
    }

    #[test]
    fn an_answering_address() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        assert!(answers(&listener.local_addr().unwrap().to_string()));
        drop(listener);
        assert!(!answers("127.0.0.1:1"));
    }
}
