//! rhizodat over HTTP/JSON (server mode, model B of
//! `docs/development/server.md`): one request per Unit of Work.
//!
//! - `POST /v1/units` runs a Unit of Work document (`rhizodat_core::document`)
//!   as one meta-transaction through `rhizodat_units::entities`, the entity
//!   types coming from the schema file the server was started with;
//! - `GET /v1/entities/{type}/{dat_id}[?known_at=HLC]` reads an entity;
//! - `GET /healthz` and `GET /metrics` (Prometheus text) for operators;
//! - with a journal, recovery runs in the background, finishing or aborting
//!   what crashed coordinators left behind.
//!
//! Between requests the server holds nothing: every lock lives inside one
//! request, so any instance can serve any request.

pub mod config;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use rhizodat_clickhouse::ClickHouseStore;
use rhizodat_core::clock::HybridLogicalClock;
use rhizodat_core::coordinator::{CommitError, Outcome};
use rhizodat_core::document::UnitDocument;
use rhizodat_core::journal::{Journal, JournalError};
use rhizodat_core::recovery::{InvalidRecovery, Recovery, RecoveryReport};
use rhizodat_core::rows::to_json;
use rhizodat_core::schema::{EntitySchema, SchemaError, StoreKind};
use rhizodat_core::store::BoxError;
use rhizodat_drevo::DrevoStore;
use rhizodat_postgres::{PostgresJournal, PostgresStore};
use rhizodat_units::UnitError;
use rhizodat_units::entities::{Entities, Entity, EntityError, Options, PartStore};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

pub use config::Config;

/// The journal table the server commits through.
pub const JOURNAL_TABLE: &str = "dat_journal";

/// How many stale records one recovery pass takes.
const RECOVERY_BATCH: usize = 100;

/// Request outcomes and recovery, counted for `/metrics`.
#[derive(Debug, Default)]
struct Metrics {
    units: [AtomicU64; UnitOutcome::ALL.len()],
    recovery_runs: AtomicU64,
    recovery_errors: AtomicU64,
    recovery_aborted: AtomicU64,
    recovery_finished: AtomicU64,
    recovery_orphans: AtomicU64,
    recovery_stuck: AtomicU64,
}

/// The outcomes of `POST /v1/units`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnitOutcome {
    Committed,
    Pending,
    Conflict,
    Refused,
    InvalidDocument,
    Unavailable,
    Aborted,
    InDoubt,
    Internal,
}

impl UnitOutcome {
    const ALL: [Self; 9] = [
        Self::Committed,
        Self::Pending,
        Self::Conflict,
        Self::Refused,
        Self::InvalidDocument,
        Self::Unavailable,
        Self::Aborted,
        Self::InDoubt,
        Self::Internal,
    ];

    /// The `/metrics` label.
    fn label(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Pending => "pending",
            Self::Conflict => "conflict",
            Self::Refused => "refused",
            Self::InvalidDocument => "invalid_document",
            Self::Unavailable => "unavailable",
            Self::Aborted => "aborted",
            Self::InDoubt => "in_doubt",
            Self::Internal => "internal",
        }
    }
}

impl Metrics {
    fn count(&self, outcome: UnitOutcome) {
        // `ALL` lists every variant in declaration order
        self.units[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    fn recovered(&self, report: &RecoveryReport) {
        let add = |counter: &AtomicU64, n: usize| {
            counter.fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
        };
        self.recovery_runs.fetch_add(1, Ordering::Relaxed);
        add(&self.recovery_aborted, report.aborted.len());
        add(&self.recovery_finished, report.finished.len());
        add(&self.recovery_orphans, report.orphans.len());
        self.recovery_stuck.store(
            u64::try_from(report.stuck.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// The Prometheus text exposition.
    fn render(&self) -> String {
        let mut out = String::from(
            "# HELP rhizodat_units_total Units of Work by outcome.\n# TYPE rhizodat_units_total counter\n",
        );
        // writing into a String cannot fail: the fmt::Result is always Ok
        for (outcome, n) in UnitOutcome::ALL.iter().zip(&self.units) {
            let _ = writeln!(
                out,
                "rhizodat_units_total{{outcome=\"{}\"}} {}",
                outcome.label(),
                n.load(Ordering::Relaxed)
            );
        }
        for (name, kind, help, value) in [
            (
                "rhizodat_recovery_runs_total",
                "counter",
                "Recovery passes.",
                &self.recovery_runs,
            ),
            (
                "rhizodat_recovery_errors_total",
                "counter",
                "Recovery passes that failed.",
                &self.recovery_errors,
            ),
            (
                "rhizodat_recovery_aborted_total",
                "counter",
                "Undecided meta-transactions recovery aborted.",
                &self.recovery_aborted,
            ),
            (
                "rhizodat_recovery_finished_total",
                "counter",
                "Committed meta-transactions recovery finished.",
                &self.recovery_finished,
            ),
            (
                "rhizodat_recovery_orphans_total",
                "counter",
                "Prepared transactions without a decision rolled back.",
                &self.recovery_orphans,
            ),
            (
                "rhizodat_recovery_stuck",
                "gauge",
                "Committed meta-transactions unfinished for too long (last pass).",
                &self.recovery_stuck,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {}",
                value.load(Ordering::Relaxed)
            );
        }
        out
    }
}

/// A running server's state: the entities, recovery and the counters.
pub struct Server {
    entities: Entities,
    recovery: Option<Recovery>,
    metrics: Metrics,
}

impl Server {
    /// A server over `entities`; `recovery` runs when [`Server::recover`] is
    /// called (by [`serve`], every interval).
    #[must_use]
    pub fn new(entities: Entities, recovery: Option<Recovery>) -> Self {
        Self {
            entities,
            recovery,
            metrics: Metrics::default(),
        }
    }

    /// One recovery pass (none without a journal).
    pub async fn recover(&self) -> Option<RecoveryReport> {
        let recovery = self.recovery.as_ref()?;
        match recovery.run_once(RECOVERY_BATCH).await {
            Ok(report) => {
                self.metrics.recovered(&report);
                if !report.stuck.is_empty() {
                    eprintln!(
                        "rhizodat-server: recovery: meta-transactions stuck unfinished: {:?}",
                        report.stuck
                    );
                }
                Some(report)
            }
            Err(e) => {
                self.metrics.recovery_errors.fetch_add(1, Ordering::Relaxed);
                eprintln!("rhizodat-server: recovery failed (retried next pass): {e}");
                None
            }
        }
    }
}

/// Why the server cannot start or keeps serving.
#[derive(Debug)]
pub enum ServerError {
    /// The schema file cannot be read.
    ReadSchema {
        /// The file.
        path: PathBuf,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The schema file is not an entity schema.
    Schema {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        source: SchemaError,
    },
    /// A `--store` names a store that holds no part of the schema's types.
    UnusedStore(String),
    /// A store refuses its DSN.
    Store {
        /// The store.
        name: String,
        /// The store's refusal.
        source: BoxError,
    },
    /// Two stores or more, and no `--journal`.
    NoJournal,
    /// The journal cannot be opened.
    Journal(JournalError),
    /// The schema does not fit the stores, or a part cannot be installed.
    Entities(EntityError),
    /// Recovery refuses its settings.
    Recovery(InvalidRecovery),
    /// The address cannot be listened on.
    Listen {
        /// The address.
        addr: std::net::SocketAddr,
        /// The I/O error.
        source: std::io::Error,
    },
    /// Serving stopped on an I/O error.
    Serve(std::io::Error),
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReadSchema { path, source } => {
                write!(f, "cannot read {}: {source}", path.display())
            }
            Self::Schema { path, source } => write!(f, "{}: {source}", path.display()),
            Self::UnusedStore(name) => {
                write!(f, "store {name:?} holds no part of the schema's types")
            }
            Self::Store { name, source } => write!(f, "store {name:?}: {source}"),
            Self::NoJournal => {
                f.write_str("two stores or more commit through a journal: give --journal")
            }
            Self::Journal(e) => write!(f, "journal: {e}"),
            Self::Entities(e) => write!(f, "{e}"),
            Self::Recovery(e) => write!(f, "recovery: {e}"),
            Self::Listen { addr, source } => write!(f, "cannot listen on {addr}: {source}"),
            Self::Serve(e) => write!(f, "serving stopped: {e}"),
        }
    }
}

impl std::error::Error for ServerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadSchema { source, .. } | Self::Listen { source, .. } | Self::Serve(source) => {
                Some(source)
            }
            Self::Schema { source, .. } => Some(source),
            Self::Store { source, .. } => Some(&**source),
            Self::Journal(e) => Some(e),
            Self::Entities(e) => Some(e),
            Self::Recovery(e) => Some(e),
            Self::UnusedStore(_) | Self::NoJournal => None,
        }
    }
}

/// The server's state from its settings: the schema file read and checked
/// against the stores, the journal opened, the parts installed if asked.
///
/// # Errors
///
/// What keeps the server from starting.
pub async fn start(config: &Config) -> Result<Server, ServerError> {
    let path = &config.schema;
    let raw = tokio::fs::read(path)
        .await
        .map_err(|source| ServerError::ReadSchema {
            path: path.clone(),
            source,
        })?;
    let schema = EntitySchema::decode(&raw).map_err(|source| ServerError::Schema {
        path: path.clone(),
        source,
    })?;
    let mut kinds: BTreeMap<&str, StoreKind> = BTreeMap::new();
    for t in &schema.types {
        for p in &t.parts {
            kinds.insert(&p.store, p.kind);
        }
    }
    let mut stores = Vec::with_capacity(config.stores.len());
    for (name, dsn) in &config.stores {
        let kind = kinds
            .get(name.as_str())
            .ok_or_else(|| ServerError::UnusedStore(name.clone()))?;
        stores.push(part_store(*kind, name, dsn)?);
    }
    let journal: Option<Arc<dyn Journal>> = match &config.journal {
        Some(dsn) => Some(Arc::new(
            PostgresJournal::open(dsn, None, JOURNAL_TABLE)
                .await
                .map_err(ServerError::Journal)?,
        )),
        None if stores.len() > 1 => return Err(ServerError::NoJournal),
        None => None,
    };
    let entities = Entities::new(
        &schema,
        stores,
        journal.clone(),
        Arc::new(HybridLogicalClock::new()),
        Options {
            default_window_ms: config.soft_delete_window_ms,
            attempts: config.attempts,
        },
    )
    .map_err(ServerError::Entities)?;
    if config.install {
        entities.install().await.map_err(ServerError::Entities)?;
    }
    let recovery = match journal {
        Some(journal) => Some(
            Recovery::new(journal, entities.participants(), config.stale_after_ms)
                .map_err(ServerError::Recovery)?,
        ),
        None => None,
    };
    Ok(Server::new(entities, recovery))
}

fn part_store(kind: StoreKind, name: &str, dsn: &str) -> Result<PartStore, ServerError> {
    let refused = |source: BoxError| ServerError::Store {
        name: name.to_owned(),
        source,
    };
    Ok(match kind {
        StoreKind::Postgres => PartStore::Postgres(Arc::new(
            PostgresStore::new(dsn, name, None).map_err(|e| refused(e.into()))?,
        )),
        StoreKind::ClickHouse => PartStore::ClickHouse(Arc::new(
            ClickHouseStore::new(dsn, name).map_err(|e| refused(e.into()))?,
        )),
        StoreKind::Drevo => PartStore::Drevo(Arc::new(
            DrevoStore::new(dsn, name).map_err(|e| refused(e.into()))?,
        )),
        StoreKind::Iceberg => PartStore::Iceberg {
            dsn: dsn.into(),
            name: name.into(),
        },
    })
}

/// The HTTP routes over `server`; requests larger than `max_body_bytes` are refused.
pub fn router(server: Arc<Server>, max_body_bytes: usize) -> Router {
    Router::new()
        .route("/v1/units", post(run_unit))
        .route("/v1/entities/{type_name}/{dat_id}", get(get_entity))
        .route(
            "/healthz",
            get(|| async { axum::Json(json!({"status": "ok"})) }),
        )
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .with_state(server)
}

/// Serve `config` until Ctrl-C (or SIGTERM), with recovery in the background.
///
/// # Errors
///
/// When the server cannot start or listen.
pub async fn serve(config: Config) -> Result<(), ServerError> {
    let server = Arc::new(start(&config).await?);
    if server.recovery.is_some() {
        let background = server.clone();
        let every = Duration::from_millis(config.recovery_interval_ms.max(1));
        tokio::spawn(async move {
            loop {
                background.recover().await;
                tokio::time::sleep(every).await;
            }
        });
    }
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .map_err(|source| ServerError::Listen {
            addr: config.listen,
            source,
        })?;
    eprintln!("rhizodat-server: listening on {}", config.listen);
    axum::serve(listener, router(server, config.max_body_bytes))
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(ServerError::Serve)
}

async fn shutdown() {
    let ctrl_c = until_signal("SIGINT", tokio::signal::ctrl_c());
    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                if s.recv().await.is_none() {
                    // the stream ended: no SIGTERM can arrive any more
                    std::future::pending::<()>().await;
                }
            }
            Err(e) => {
                eprintln!("rhizodat-server: cannot watch SIGTERM ({e}); stop it with SIGINT");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}

/// Resolve when `signal` arrives. A signal that cannot be watched never
/// resolves (and says so): it must not read as the signal itself and stop
/// the server.
async fn until_signal(name: &str, signal: impl Future<Output = std::io::Result<()>>) {
    if let Err(e) = signal.await {
        eprintln!("rhizodat-server: cannot watch {name} ({e}); it will not stop the server");
        std::future::pending::<()>().await;
    }
}

fn reply(status: StatusCode, body: &Value) -> Response {
    (status, axum::Json(body.clone())).into_response()
}

async fn run_unit(State(server): State<Arc<Server>>, body: Bytes) -> Response {
    let (status, outcome, body) = match UnitDocument::decode(&body) {
        Err(e) => (
            StatusCode::BAD_REQUEST,
            UnitOutcome::InvalidDocument,
            json!({"error": "invalid_document", "message": e.to_string()}),
        ),
        Ok(doc) => match server.entities.run(&doc).await {
            Ok(Outcome::Committed {
                dat_txn,
                dat_tx_time,
            }) => (
                StatusCode::OK,
                UnitOutcome::Committed,
                json!({"status": "committed", "dat_txn": dat_txn.to_string(), "dat_tx_time": dat_tx_time}),
            ),
            Ok(Outcome::Pending {
                dat_txn,
                dat_tx_time,
                ..
            }) => (
                StatusCode::ACCEPTED,
                UnitOutcome::Pending,
                json!({"status": "pending", "dat_txn": dat_txn.to_string(), "dat_tx_time": dat_tx_time}),
            ),
            Err(e) => refusal(&e),
        },
    };
    server.metrics.count(outcome);
    reply(status, &body)
}

/// An entity error as a status, a `/metrics` outcome and a JSON body.
fn refusal(e: &EntityError) -> (StatusCode, UnitOutcome, Value) {
    let message = e.to_string();
    let refused = |error: &str| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            UnitOutcome::Refused,
            json!({"error": error, "message": message}),
        )
    };
    match e {
        EntityError::Conflict(c) => (
            StatusCode::CONFLICT,
            UnitOutcome::Conflict,
            json!({"error": "version_conflict", "message": message, "conflict": {
                "type": c.type_name, "dat_id": c.dat_id.to_string(),
                "expected": c.expected, "actual": c.actual}}),
        ),
        EntityError::UnknownType(_)
        | EntityError::Invalid(_)
        | EntityError::Value { .. }
        | EntityError::Schema(_)
        | EntityError::Part { .. } => refused("invalid"),
        EntityError::Exists(_) => refused("exists"),
        EntityError::NotFound(_) => refused("not_found"),
        EntityError::NotRestorable(_) => refused("not_restorable"),
        EntityError::Store(_)
        | EntityError::Commit(
            UnitError::Connect(_)
            | UnitError::Commit(CommitError::Aborted {
                retryable: true, ..
            }),
        ) => (
            StatusCode::SERVICE_UNAVAILABLE,
            UnitOutcome::Unavailable,
            json!({"error": "unavailable", "message": message, "retryable": true}),
        ),
        EntityError::Commit(UnitError::Commit(CommitError::InDoubt { dat_txn, .. })) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            UnitOutcome::InDoubt,
            json!({"error": "in_doubt", "message": message, "dat_txn": dat_txn.to_string()}),
        ),
        EntityError::Internal(_) | EntityError::InRuntime => (
            StatusCode::INTERNAL_SERVER_ERROR,
            UnitOutcome::Internal,
            json!({"error": "internal", "message": message, "retryable": true}),
        ),
        EntityError::Commit(UnitError::Commit(
            CommitError::Aborted { .. } | CommitError::Invalid(_),
        )) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            UnitOutcome::Aborted,
            json!({"error": "aborted", "message": message, "retryable": false}),
        ),
    }
}

/// The query of `GET /v1/entities/...`.
#[derive(Deserialize)]
struct Read {
    known_at: Option<i64>,
}

fn entity_json(type_name: &str, entity: &Entity) -> Value {
    let fields: serde_json::Map<String, Value> = entity
        .fields
        .iter()
        .map(|(name, value)| (name.clone(), to_json(value)))
        .collect();
    json!({"type": type_name, "dat_id": entity.dat_id.to_string(),
           "dat_version": entity.dat_version, "created": entity.created,
           "deleted": entity.deleted, "fields": fields})
}

async fn get_entity(
    State(server): State<Arc<Server>>,
    Path((type_name, dat_id)): Path<(String, String)>,
    Query(read): Query<Read>,
) -> Response {
    let Ok(dat_id) = dat_id.parse::<Uuid>() else {
        return reply(
            StatusCode::BAD_REQUEST,
            &json!({"error": "invalid", "message": format!("not a dat_id: {dat_id:?}")}),
        );
    };
    match server.entities.get(&type_name, dat_id, read.known_at).await {
        Ok(Some(entity)) => reply(StatusCode::OK, &entity_json(&type_name, &entity)),
        Ok(None) => reply(
            StatusCode::NOT_FOUND,
            &json!({"error": "not_found", "message": format!("{type_name} {dat_id}")}),
        ),
        Err(e @ EntityError::UnknownType(_)) => reply(
            StatusCode::NOT_FOUND,
            &json!({"error": "unknown_type", "message": e.to_string()}),
        ),
        Err(e) => reply(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error": "unavailable", "message": e.to_string(), "retryable": true}),
        ),
    }
}

async fn metrics(State(server): State<Arc<Server>>) -> Response {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        server.metrics.render(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizodat_core::store::VersionConflict;

    #[test]
    fn every_entity_error_has_a_status() {
        let id = Uuid::nil();
        let cases = [
            (EntityError::Invalid("x".into()), 422, "invalid"),
            (EntityError::UnknownType("x".into()), 422, "invalid"),
            (
                EntityError::Value {
                    type_name: "t".into(),
                    source: "list".into(),
                },
                422,
                "invalid",
            ),
            (EntityError::Internal("clock".into()), 500, "internal"),
            (EntityError::InRuntime, 500, "internal"),
            (EntityError::Schema("x".into()), 422, "invalid"),
            (EntityError::Exists("x".into()), 422, "exists"),
            (EntityError::NotFound("x".into()), 422, "not_found"),
            (
                EntityError::NotRestorable("x".into()),
                422,
                "not_restorable",
            ),
            (EntityError::Store("down".into()), 503, "unavailable"),
            (
                EntityError::Conflict(VersionConflict {
                    type_name: "t".into(),
                    dat_id: id,
                    expected: 1,
                    actual: Some(2),
                }),
                409,
                "version_conflict",
            ),
            (
                EntityError::Commit(UnitError::Commit(CommitError::Aborted {
                    dat_txn: id,
                    retryable: true,
                    cause: "busy".into(),
                })),
                503,
                "unavailable",
            ),
            (
                EntityError::Commit(UnitError::Commit(CommitError::Aborted {
                    dat_txn: id,
                    retryable: false,
                    cause: "bad value".into(),
                })),
                422,
                "aborted",
            ),
            (
                EntityError::Commit(UnitError::Commit(CommitError::Invalid("x".into()))),
                422,
                "aborted",
            ),
            (
                EntityError::Commit(UnitError::Commit(CommitError::InDoubt {
                    dat_txn: id,
                    cause: "lost".into(),
                })),
                500,
                "in_doubt",
            ),
        ];
        for (error, status, kind) in cases {
            let (got, _, body) = refusal(&error);
            assert_eq!(got.as_u16(), status, "{error}");
            assert_eq!(body["error"], kind);
        }
    }

    #[test]
    fn metrics_render_every_outcome() {
        let m = Metrics::default();
        m.count(UnitOutcome::Conflict);
        m.count(UnitOutcome::Conflict);
        m.count(UnitOutcome::Internal);
        m.recovered(&RecoveryReport {
            aborted: vec![Uuid::nil()],
            stuck: vec![Uuid::nil(), Uuid::nil()],
            ..RecoveryReport::default()
        });
        let text = m.render();
        assert!(text.contains("rhizodat_units_total{outcome=\"conflict\"} 2\n"));
        assert!(text.contains("rhizodat_units_total{outcome=\"committed\"} 0\n"));
        assert!(text.contains("rhizodat_units_total{outcome=\"internal\"} 1\n"));
        for (i, outcome) in UnitOutcome::ALL.iter().enumerate() {
            assert_eq!(*outcome as usize, i, "ALL is in declaration order");
        }
        assert!(text.contains("rhizodat_recovery_runs_total 1\n"));
        assert!(text.contains("rhizodat_recovery_aborted_total 1\n"));
        assert!(text.contains("rhizodat_recovery_stuck 2\n"));
    }

    #[test]
    fn entities_have_tagged_fields() {
        use rhizodat_core::rows::RowValue;
        let entity = Entity {
            dat_id: Uuid::nil(),
            dat_version: Some(7),
            created: Some(3),
            deleted: false,
            fields: vec![
                ("n".into(), RowValue::Int(3)),
                ("d".into(), RowValue::Date("2026-12-14".into())),
            ],
        };
        let body = entity_json("t.T", &entity);
        assert_eq!(
            body["fields"],
            json!({"n": 3, "d": {"$": "date", "v": "2026-12-14"}})
        );
        assert_eq!(
            (&body["dat_version"], &body["created"]),
            (&json!(7), &json!(3))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_signal_that_cannot_be_watched_does_not_stop_the_server() {
        let failed = until_signal("SIGTEST", async {
            Err(std::io::Error::other("no handler"))
        });
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), failed)
                .await
                .is_err(),
            "a failed registration must not read as the signal"
        );
        let arrived = until_signal("SIGTEST", async { Ok(()) });
        assert!(
            tokio::time::timeout(Duration::from_secs(1), arrived)
                .await
                .is_ok()
        );
    }
}
