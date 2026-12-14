//! The server's routes against the compose PostgreSQL: a Unit of Work per
//! request, the refusals as HTTP statuses, reads, metrics, and a schema over
//! two stores committed through the journal with recovery.
//!
//! The DSN comes from `RHIZODAT_TEST_PG_DSN`, else from `.env.test` (skipped
//! with a hint when nothing listens there).

// One test walks a whole session of requests against one server.
#![allow(clippy::too_many_lines)]

use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rhizodat_core::identity::IdGenerator;
use rhizodat_postgres::PostgresStore;
use rhizodat_server::{Config, Server, router, start};
use serde_json::{Value, json};
use tower::ServiceExt;

fn pg_dsn() -> Option<String> {
    if let Ok(dsn) = std::env::var("RHIZODAT_TEST_PG_DSN") {
        return Some(dsn);
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env.test");
    let dsn = std::fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("RHIZODAT_TEST_PG_DSN="))?
        .to_owned();
    let up = ("127.0.0.1", 55440)
        .to_socket_addrs()
        .ok()
        .and_then(|mut a| a.next())
        .is_some_and(|a| TcpStream::connect_timeout(&a, Duration::from_millis(500)).is_ok());
    if up {
        Some(dsn)
    } else {
        eprintln!(
            "skipped: PostgreSQL from .env.test is not running (docker compose up -d --wait)"
        );
        None
    }
}

fn suffix() -> String {
    IdGenerator::new().generate().unwrap().simple().to_string()[20..].to_owned()
}

fn id() -> String {
    IdGenerator::new().generate().unwrap().to_string()
}

/// Schemas and a schema file for one test, removed after.
struct Fixture {
    dsn: String,
    schemas: Vec<String>,
    dir: PathBuf,
}

impl Fixture {
    async fn new(schemas: usize) -> Option<Self> {
        let dsn = pg_dsn()?;
        let base = format!("server_{}", suffix());
        let schemas: Vec<String> = (0..schemas).map(|i| format!("{base}_{i}")).collect();
        let admin = PostgresStore::new(&dsn, "setup", None).unwrap();
        for s in &schemas {
            admin
                .run_sql(&[format!("CREATE SCHEMA {s}")])
                .await
                .unwrap();
        }
        let dir = std::env::temp_dir().join(&base);
        std::fs::create_dir_all(&dir).unwrap();
        Some(Self { dsn, schemas, dir })
    }

    /// The DSN of schema `i`.
    fn dsn(&self, i: usize) -> String {
        let sep = if self.dsn.contains('?') { '&' } else { '?' };
        format!("{}{sep}schema={}", self.dsn, self.schemas[i])
    }

    fn schema_file(&self, schema: &Value) -> PathBuf {
        let path = self.dir.join("schema.json");
        std::fs::write(&path, schema.to_string()).unwrap();
        path
    }

    async fn drop(self) {
        let admin = PostgresStore::new(&self.dsn, "cleanup", None).unwrap();
        for s in &self.schemas {
            admin
                .run_sql(&[format!("DROP SCHEMA {s} CASCADE")])
                .await
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn config(args: &[String]) -> Config {
    Config::parse(args.iter().cloned()).unwrap()
}

fn customers() -> Value {
    json!({"v": 1, "types": [
        {"type": "crm.Customer", "valid_time": false, "soft_delete": {"window_ms": null}, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_customer", "fields": [
                {"name": "name", "type": "text"},
                {"name": "joined", "type": "date"}]}]}]})
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<String>) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, Body::from))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, value)
}

async fn unit(app: &Router, ops: &Value) -> (StatusCode, Value) {
    call(
        app,
        "POST",
        "/v1/units",
        Some(json!({"v": 1, "ops": ops}).to_string()),
    )
    .await
}

#[tokio::test]
async fn units_reads_and_refusals_over_http() {
    let Some(f) = Fixture::new(1).await else {
        return;
    };
    let schema = f.schema_file(&customers());
    let server = Arc::new(
        start(&config(&[
            "--schema".into(),
            schema.display().to_string(),
            "--store".into(),
            format!("pg={}", f.dsn(0)),
            "--install".into(),
        ]))
        .await
        .unwrap(),
    );
    let app = router(server.clone(), 4096);

    assert_eq!(
        call(&app, "GET", "/healthz", None).await,
        (StatusCode::OK, json!({"status": "ok"}))
    );

    let ada = id();
    let (status, body) = unit(
        &app,
        &json!([{"op": "add", "type": "crm.Customer", "dat_id": ada,
                 "fields": {"name": "Ada", "joined": {"$": "date", "v": "2026-12-14"}}}]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "committed");
    let first = body["dat_tx_time"].as_i64().unwrap();

    let (status, read) = call(
        &app,
        "GET",
        &format!("/v1/entities/crm.Customer/{ada}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(read["dat_version"], first);
    assert_eq!(read["deleted"], false);
    assert_eq!(
        read["fields"],
        json!({"name": "Ada", "joined": {"$": "date", "v": "2026-12-14"}})
    );

    let update = |version: i64| {
        json!([{"op": "update", "type": "crm.Customer", "dat_id": ada,
                "fields": {"name": "Ada L."}, "dat_version": version}])
    };
    let (status, body) = unit(&app, &update(first)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let second = body["dat_tx_time"].as_i64().unwrap();
    // the stale write: 409 with what is current, for the client to reread
    let (status, body) = unit(&app, &update(first)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "version_conflict");
    assert_eq!(
        body["conflict"],
        json!({"type": "crm.Customer", "dat_id": ada, "expected": first, "actual": second})
    );
    // as known at the first version
    let (_, then) = call(
        &app,
        "GET",
        &format!("/v1/entities/crm.Customer/{ada}?known_at={first}"),
        None,
    )
    .await;
    assert_eq!(then["fields"]["name"], "Ada");

    let add = json!([{"op": "add", "type": "crm.Customer", "dat_id": ada, "fields": {}}]);
    let (status, body) = unit(&app, &add).await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("exists"))
    );
    let (status, body) = unit(
        &app,
        &json!([{"op": "add", "type": "crm.Nope", "dat_id": ada, "fields": {}}]),
    )
    .await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("invalid"))
    );
    let (status, body) = call(
        &app,
        "POST",
        "/v1/units",
        Some("{\"v\": 1, \"ops\": []}".into()),
    )
    .await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::BAD_REQUEST, &json!("invalid_document"))
    );
    let (status, _) = call(
        &app,
        "POST",
        "/v1/units",
        Some(format!("\"{}\"", "x".repeat(5000))),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    // soft delete: still readable, marked deleted
    let (status, _) = unit(
        &app,
        &json!([{"op": "delete", "type": "crm.Customer", "dat_id": ada}]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, read) = call(
        &app,
        "GET",
        &format!("/v1/entities/crm.Customer/{ada}"),
        None,
    )
    .await;
    assert_eq!(read["deleted"], true);

    let (status, body) = call(
        &app,
        "GET",
        &format!("/v1/entities/crm.Customer/{}", id()),
        None,
    )
    .await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::NOT_FOUND, &json!("not_found"))
    );
    let (status, body) = call(&app, "GET", &format!("/v1/entities/crm.Nope/{ada}"), None).await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::NOT_FOUND, &json!("unknown_type"))
    );
    let (status, _) = call(&app, "GET", "/v1/entities/crm.Customer/not-an-id", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, Value::String(metrics)) = call(&app, "GET", "/metrics", None).await else {
        panic!("metrics are text")
    };
    assert_eq!(status, StatusCode::OK);
    for line in [
        "rhizodat_units_total{outcome=\"committed\"} 3",
        "rhizodat_units_total{outcome=\"conflict\"} 1",
        "rhizodat_units_total{outcome=\"refused\"} 2",
        "rhizodat_units_total{outcome=\"invalid_document\"} 1",
    ] {
        assert!(metrics.contains(line), "{line} in\n{metrics}");
    }
    // one store, no journal: nothing to recover
    assert!(server.recover().await.is_none());
    f.drop().await;
}

#[tokio::test]
async fn two_stores_commit_through_the_journal_and_recover() {
    let Some(f) = Fixture::new(3).await else {
        return;
    };
    let schema = f.schema_file(&json!({"v": 1, "types": [
        {"type": "crm.Order", "valid_time": false, "soft_delete": null, "parts": [
            {"store": "orders", "kind": "postgres", "table": "crm_order", "fields": [
                {"name": "customer", "type": "text"}]},
            {"store": "billing", "kind": "postgres", "table": "crm_order", "fields": [
                {"name": "total", "type": "numeric"}]}]}]}));
    let args = |journal: bool| {
        let mut args = vec![
            "--schema".into(),
            schema.display().to_string(),
            "--store".into(),
            format!("orders={}", f.dsn(0)),
            "--store".into(),
            format!("billing={}", f.dsn(1)),
            "--install".into(),
        ];
        if journal {
            args.extend(["--journal".into(), f.dsn(2)]);
        }
        args
    };
    let refused = start(&config(&args(false))).await.err().unwrap();
    assert!(refused.contains("--journal"), "{refused}");

    let server: Arc<Server> = Arc::new(start(&config(&args(true))).await.unwrap());
    let app = router(server.clone(), 1 << 20);
    let order = id();
    let (status, body) = unit(
        &app,
        &json!([{"op": "add", "type": "crm.Order", "dat_id": order,
                 "fields": {"customer": "Ada", "total": {"$": "decimal", "v": "12.50"}}}]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, read) = call(
        &app,
        "GET",
        &format!("/v1/entities/crm.Order/{order}"),
        None,
    )
    .await;
    assert_eq!(
        read["fields"],
        json!({"customer": "Ada", "total": {"$": "decimal", "v": "12.50"}})
    );

    let report = server.recover().await.expect("a journal: recovery runs");
    assert!(
        report.aborted.is_empty() && report.stuck.is_empty(),
        "{report:?}"
    );
    assert!(
        server
            .metrics()
            .render()
            .contains("rhizodat_recovery_runs_total 1\n")
    );
    f.drop().await;
}

#[tokio::test]
async fn start_refuses_what_cannot_run() {
    let dir = std::env::temp_dir().join(format!("server_start_{}", suffix()));
    std::fs::create_dir_all(&dir).unwrap();
    let missing = dir.join("missing.json");
    let error = start(&config(&[
        "--schema".into(),
        missing.display().to_string(),
        "--store".into(),
        "pg=postgresql://u@127.0.0.1:1/db".into(),
    ]))
    .await
    .err()
    .unwrap();
    assert!(error.contains("cannot read"), "{error}");

    let bad = dir.join("bad.json");
    std::fs::write(&bad, "{\"v\": 2}").unwrap();
    let error = start(&config(&[
        "--schema".into(),
        bad.display().to_string(),
        "--store".into(),
        "pg=postgresql://u@127.0.0.1:1/db".into(),
    ]))
    .await
    .err()
    .unwrap();
    assert!(error.contains("bad.json"), "{error}");

    let good = dir.join("schema.json");
    std::fs::write(&good, customers().to_string()).unwrap();
    for (store, message) in [
        ("other=postgresql://u@127.0.0.1:1/db", "holds no part"),
        ("pg=not a dsn", "store \"pg\""),
    ] {
        let error = start(&config(&[
            "--schema".into(),
            good.display().to_string(),
            "--store".into(),
            store.into(),
        ]))
        .await
        .err()
        .unwrap();
        assert!(error.contains(message), "{store}: {error}");
    }
    // a schema store without a DSN: the entities refuse it
    let error = start(&config(&[
        "--schema".into(),
        good.display().to_string(),
        "--store".into(),
        "pg=postgresql://u@127.0.0.1:1/db".into(),
        "--store".into(),
        "other=postgresql://u@127.0.0.1:1/db".into(),
    ]))
    .await
    .err()
    .unwrap();
    assert!(error.contains("holds no part"), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}
