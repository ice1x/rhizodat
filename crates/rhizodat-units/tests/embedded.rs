//! Entities over one embedded drevo store and nothing else: the build a
//! Rust tool with its own drevo graph uses (`--no-default-features
//! --features drevo-embedded`). No service runs; the graph lives in memory.

#![cfg(feature = "drevo-embedded")]

use std::sync::Arc;

use rhizodat_core::clock::HybridLogicalClock;
use rhizodat_core::coordinator::Outcome;
use rhizodat_core::document::UnitDocument;
use rhizodat_core::identity::IdGenerator;
use rhizodat_core::rows::RowValue;
use rhizodat_core::schema::EntitySchema;
use rhizodat_drevo::DrevoStore;
use rhizodat_units::entities::{Entities, EntityError, Options, PartStore};
use serde_json::{Value, json};

async fn entities() -> Entities {
    let schema = json!({"v": 1, "types": [
        {"type": "dv.Name", "valid_time": false, "soft_delete": {"window_ms": null}, "parts": [
            {"store": "graph", "kind": "drevo", "table": "dv_name", "fields": [
                {"name": "name", "type": "native"},
                {"name": "status", "type": "native"}]}]}]});
    let schema = EntitySchema::decode(schema.to_string().as_bytes()).unwrap();
    let graph = DrevoStore::new("drevo+mem://", "graph").unwrap();
    let entities = Entities::new(
        &schema,
        vec![PartStore::Drevo(Arc::new(graph))],
        None,
        Arc::new(HybridLogicalClock::new()),
        Options::default(),
    )
    .unwrap();
    entities.install().await.unwrap();
    entities
}

async fn run(entities: &Entities, ops: &Value) -> Result<i64, EntityError> {
    let doc = UnitDocument::decode(json!({"v": 1, "ops": ops}).to_string().as_bytes()).unwrap();
    match entities.run(&doc).await? {
        Outcome::Committed { dat_tx_time, .. } => Ok(dat_tx_time.expect("something was written")),
        other @ Outcome::Pending { .. } => panic!("not committed: {other:?}"),
    }
}

fn status(entities: &rhizodat_units::entities::Entity) -> &RowValue {
    &entities
        .fields
        .iter()
        .find(|(n, _)| n == "status")
        .unwrap()
        .1
}

#[tokio::test]
async fn an_embedded_graph_keeps_entity_versions() {
    let entities = entities().await;
    let id = IdGenerator::new().generate().unwrap();
    let first = run(
        &entities,
        &json!([{"op": "add", "type": "dv.Name", "dat_id": id.to_string(),
                 "fields": {"name": "parse_dsn", "status": "draft"}}]),
    )
    .await
    .unwrap();
    let second = run(
        &entities,
        &json!([{"op": "update", "type": "dv.Name", "dat_id": id.to_string(), "dat_version": first,
                 "fields": {"name": "parse_dsn", "status": "reviewed"}}]),
    )
    .await
    .unwrap();

    let now = entities.get("dv.Name", id, None).await.unwrap().unwrap();
    assert_eq!(
        (now.dat_version, now.created, status(&now)),
        (Some(second), Some(first), &RowValue::Str("reviewed".into()))
    );
    let then = entities
        .get("dv.Name", id, Some(first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status(&then), &RowValue::Str("draft".into()));

    // a writer that read the first version loses
    let stale = run(
        &entities,
        &json!([{"op": "update", "type": "dv.Name", "dat_id": id.to_string(), "dat_version": first,
                 "fields": {"name": "parse_dsn", "status": "rejected"}}]),
    )
    .await;
    assert!(
        matches!(&stale, Err(EntityError::Conflict(c)) if c.actual == Some(second)),
        "{stale:?}"
    );
}

#[test]
fn a_bolt_dsn_needs_the_bolt_feature() {
    let bolt = DrevoStore::new("drevo+bolt://u:p@127.0.0.1:1", "graph");
    if cfg!(feature = "drevo-bolt") {
        assert!(bolt.is_ok());
    } else {
        let error = bolt.err().unwrap().to_string();
        assert!(error.contains("`bolt` feature"), "{error}");
    }
}
