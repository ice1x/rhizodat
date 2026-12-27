//! The server's settings, from its command line.

use std::net::SocketAddr;
use std::path::PathBuf;

/// The default address: local only, an operator opens it up on purpose.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:8650";

/// The usage text.
pub const USAGE: &str = "\
usage: rhizodat-server --schema FILE --store NAME=DSN... [--journal DSN]
                       [--listen ADDR] [--install] [--attempts N]
                       [--soft-delete-window-ms MS] [--max-body-bytes N]
                       [--recovery-interval-ms MS] [--stale-after-ms MS]

  --schema FILE              the entity schema file (`rhizodat schema ... -o FILE`)
  --store NAME=DSN           a store the schema names, with its DSN (repeat)
  --journal DSN              the PostgreSQL journal; required with two stores or more
  --listen ADDR              where to listen (default 127.0.0.1:8650)
  --install                  create the parts' tables (and indexes) if missing
  --attempts N               runs of a document while it aborts retryably (default 3)
  --soft-delete-window-ms MS window of types without their own (default 30 days)
  --max-body-bytes N         largest request (default 16 MiB)
  --recovery-interval-ms MS  between recovery passes (default 5000)
  --stale-after-ms MS        a journal record recovery may take over (default 30000)
";

/// What `rhizodat-server` was started with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The entity schema file.
    pub schema: PathBuf,
    /// Each store: its name and DSN.
    pub stores: Vec<(String, String)>,
    /// The journal's DSN.
    pub journal: Option<String>,
    /// Where to listen.
    pub listen: SocketAddr,
    /// Whether to create the parts' tables at start.
    pub install: bool,
    /// Runs of a document while it aborts retryably.
    pub attempts: u32,
    /// The soft-delete window of types without their own.
    pub soft_delete_window_ms: i64,
    /// The largest request body.
    pub max_body_bytes: usize,
    /// The pause between recovery passes.
    pub recovery_interval_ms: u64,
    /// How old a journal record is before recovery takes it over.
    pub stale_after_ms: i64,
}

fn number<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("{flag} takes a number, not {value:?}"))
}

impl Config {
    /// The settings in `args` (without the program name).
    ///
    /// # Errors
    ///
    /// What is wrong with them, for the operator.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut schema = None;
        let mut stores: Vec<(String, String)> = Vec::new();
        let mut config = Self {
            schema: PathBuf::new(),
            stores: Vec::new(),
            journal: None,
            listen: DEFAULT_LISTEN.parse().map_err(|_| "bad default address")?,
            install: false,
            attempts: rhizodat_units::entities::DEFAULT_ATTEMPTS,
            soft_delete_window_ms: rhizodat_units::entities::DEFAULT_WINDOW_MS,
            max_body_bytes: 16 << 20,
            recovery_interval_ms: 5_000,
            stale_after_ms: 30_000,
        };
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            if flag == "--install" {
                config.install = true;
                continue;
            }
            let value = args.next().ok_or_else(|| format!("{flag} takes a value"))?;
            match flag.as_str() {
                "--schema" => schema = Some(PathBuf::from(value)),
                "--store" => {
                    let (name, dsn) = value
                        .split_once('=')
                        .filter(|(n, d)| !n.is_empty() && !d.is_empty())
                        .ok_or_else(|| format!("--store takes NAME=DSN, not {value:?}"))?;
                    if stores.iter().any(|(n, _)| n == name) {
                        return Err(format!("store {name:?} is given twice"));
                    }
                    stores.push((name.to_owned(), dsn.to_owned()));
                }
                "--journal" => config.journal = Some(value),
                "--listen" => {
                    config.listen = value
                        .parse()
                        .map_err(|_| format!("--listen takes HOST:PORT, not {value:?}"))?;
                }
                "--attempts" => config.attempts = number(&flag, &value)?,
                "--soft-delete-window-ms" => config.soft_delete_window_ms = number(&flag, &value)?,
                "--max-body-bytes" => config.max_body_bytes = number(&flag, &value)?,
                "--recovery-interval-ms" => config.recovery_interval_ms = number(&flag, &value)?,
                "--stale-after-ms" => config.stale_after_ms = number(&flag, &value)?,
                other => return Err(format!("unknown option {other:?}")),
            }
        }
        config.schema = schema.ok_or("--schema is required")?;
        if stores.is_empty() {
            return Err("at least one --store is required".to_owned());
        }
        if config.attempts == 0 || config.soft_delete_window_ms <= 0 || config.stale_after_ms <= 0 {
            return Err(
                "--attempts, --soft-delete-window-ms and --stale-after-ms must be positive"
                    .to_owned(),
            );
        }
        config.stores = stores;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Config, String> {
        Config::parse(args.iter().map(|a| (*a).to_owned()))
    }

    #[test]
    fn defaults_and_every_option() {
        let c = parse(&["--schema", "s.json", "--store", "pg=postgresql://h/db"]).unwrap();
        assert_eq!(c.schema, PathBuf::from("s.json"));
        assert_eq!(
            c.stores,
            [("pg".to_owned(), "postgresql://h/db".to_owned())]
        );
        assert_eq!((c.journal, c.install, c.attempts), (None, false, 3));
        assert_eq!(c.listen.to_string(), DEFAULT_LISTEN);

        let c = parse(&[
            "--schema",
            "s.json",
            "--store",
            "pg=a=b",
            "--store",
            "g=drevo+bolt://h",
            "--journal",
            "postgresql://j",
            "--listen",
            "0.0.0.0:9000",
            "--install",
            "--attempts",
            "5",
            "--soft-delete-window-ms",
            "10",
            "--max-body-bytes",
            "100",
            "--recovery-interval-ms",
            "7",
            "--stale-after-ms",
            "8",
        ])
        .unwrap();
        assert_eq!(c.stores[0], ("pg".to_owned(), "a=b".to_owned()));
        assert_eq!(c.journal.as_deref(), Some("postgresql://j"));
        assert_eq!(c.listen.port(), 9000);
        assert!(c.install);
        assert_eq!(
            (
                c.attempts,
                c.soft_delete_window_ms,
                c.max_body_bytes,
                c.recovery_interval_ms,
                c.stale_after_ms
            ),
            (5, 10, 100, 7, 8)
        );
    }

    #[test]
    fn refusals() {
        for (args, message) in [
            (&["--store", "pg=x"][..], "--schema is required"),
            (&["--schema", "s"][..], "at least one --store"),
            (&["--schema", "s", "--store", "pg"][..], "NAME=DSN"),
            (&["--schema", "s", "--store", "=x"][..], "NAME=DSN"),
            (
                &["--schema", "s", "--store", "a=x", "--store", "a=y"][..],
                "twice",
            ),
            (&["--schema"][..], "takes a value"),
            (
                &["--schema", "s", "--store", "a=x", "--listen", "here"][..],
                "HOST:PORT",
            ),
            (
                &["--schema", "s", "--store", "a=x", "--attempts", "many"][..],
                "a number",
            ),
            (
                &["--schema", "s", "--store", "a=x", "--attempts", "0"][..],
                "positive",
            ),
            (
                &["--schema", "s", "--store", "a=x", "--stale-after-ms", "-1"][..],
                "positive",
            ),
            (&["--schema", "s", "--bogus", "1"][..], "unknown option"),
        ] {
            let error = parse(args).unwrap_err();
            assert!(error.contains(message), "{args:?}: {error}");
        }
    }
}
