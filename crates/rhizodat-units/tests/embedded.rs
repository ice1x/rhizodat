//! Entities over one embedded drevo store and nothing else: the build a
//! Rust tool with its own drevo graph uses (`--no-default-features
//! --features drevo-embedded`). No service runs; the graph lives in memory.

#![cfg(feature = "drevo-embedded")]

use std::sync::Arc;

use rhizodat_core::clock::HybridLogicalClock;
use rhizodat_core::coordinator::Outcome;
use rhizodat_core::document::UnitDocument;
use rhizodat_core::identity::IdGenerator;
use rhizodat_core::identity::natural_id;
use rhizodat_core::rows::RowValue;
use rhizodat_core::schema::EntitySchema;
use rhizodat_drevo::DrevoStore;
use rhizodat_units::entities::{BlockingEntities, Entities, EntityError, Options, PartStore};
use serde_json::{Value, json};

fn unstarted() -> Entities {
    let schema = json!({"v": 1, "types": [
        {"type": "dv.Name", "valid_time": false, "soft_delete": {"window_ms": null}, "parts": [
            {"store": "graph", "kind": "drevo", "table": "dv_name", "fields": [
                {"name": "name", "type": "native"},
                {"name": "status", "type": "native"}]}]}]});
    let schema = EntitySchema::decode(schema.to_string().as_bytes()).unwrap();
    let graph = DrevoStore::new("drevo+mem://", "graph").unwrap();
    Entities::new(
        &schema,
        vec![PartStore::Drevo(Arc::new(graph))],
        None,
        Arc::new(HybridLogicalClock::new()),
        Options::default(),
    )
    .unwrap()
}

async fn entities() -> Entities {
    let entities = unstarted();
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

fn ids(entities: &[rhizodat_units::entities::Entity]) -> Vec<uuid::Uuid> {
    entities.iter().map(|e| e.dat_id).collect()
}

#[tokio::test]
async fn versions_are_every_committed_version_oldest_first() {
    let entities = entities().await;
    let id = IdGenerator::new().generate().unwrap();
    let d = id.to_string();
    let mut times = Vec::new();
    for ops in [
        json!([{"op": "add", "type": "dv.Name", "dat_id": d, "fields": {"name": "n", "status": "draft"}}]),
        json!([{"op": "update", "type": "dv.Name", "dat_id": d, "fields": {"name": "n", "status": "reviewed"}}]),
        json!([{"op": "delete", "type": "dv.Name", "dat_id": d}]),
    ] {
        times.push(run(&entities, &ops).await.unwrap());
    }
    let versions = entities.versions("dv.Name", id).await.unwrap();
    assert_eq!(
        versions
            .iter()
            .map(|v| (
                v.dat_version.unwrap(),
                v.created,
                v.deleted,
                status(v).clone()
            ))
            .collect::<Vec<_>>(),
        [
            (
                times[0],
                Some(times[0]),
                false,
                RowValue::Str("draft".into())
            ),
            (
                times[1],
                Some(times[0]),
                false,
                RowValue::Str("reviewed".into())
            ),
            (
                times[2],
                Some(times[0]),
                true,
                RowValue::Str("reviewed".into())
            ),
        ]
    );
    let none = IdGenerator::new().generate().unwrap();
    assert_eq!(entities.versions("dv.Name", none).await.unwrap(), []);
    assert!(matches!(
        entities.versions("dv.Nope", id).await,
        Err(EntityError::UnknownType(t)) if t == "dv.Nope"
    ));
}

#[tokio::test]
async fn list_gives_the_current_entities_of_a_type() {
    let entities = entities().await;
    let idgen = IdGenerator::new();
    let (a, b, c, gone) = (
        idgen.generate().unwrap(),
        idgen.generate().unwrap(),
        idgen.generate().unwrap(),
        idgen.generate().unwrap(),
    );
    let add = |id: uuid::Uuid, name: &str, status: &str| {
        json!({"op": "add", "type": "dv.Name", "dat_id": id.to_string(),
               "fields": {"name": name, "status": status}})
    };
    let before_c = run(
        &entities,
        &json!([
            add(a, "a", "reviewed"),
            add(b, "b", "draft"),
            add(gone, "g", "reviewed")
        ]),
    )
    .await
    .unwrap();
    run(&entities, &json!([add(c, "c", "reviewed")]))
        .await
        .unwrap();
    run(
        &entities,
        &json!([{"op": "update", "type": "dv.Name", "dat_id": b.to_string(),
                 "fields": {"name": "b", "status": "reviewed"}},
                {"op": "delete", "type": "dv.Name", "dat_id": gone.to_string()}]),
    )
    .await
    .unwrap();

    let mut live = vec![a, b, c];
    live.sort();
    let all = entities.list("dv.Name", None, None).await.unwrap();
    assert_eq!(
        ids(&all),
        live,
        "soft deletes are left out, ordered by dat_id"
    );
    assert!(
        all.iter()
            .all(|e| status(e) == &RowValue::Str("reviewed".into()))
    );

    // only the latest version counts for a filter
    let drafts = entities
        .list(
            "dv.Name",
            Some(("status", &RowValue::Str("draft".into()))),
            None,
        )
        .await
        .unwrap();
    assert_eq!(drafts, []);
    let named = entities
        .list("dv.Name", Some(("name", &RowValue::Str("c".into()))), None)
        .await
        .unwrap();
    assert_eq!(ids(&named), [c]);

    // as known at a moment: what was current then
    let then = entities
        .list("dv.Name", None, Some(before_c))
        .await
        .unwrap();
    let mut was = vec![a, b, gone];
    was.sort();
    assert_eq!(ids(&then), was);
    let drafts_then = entities
        .list(
            "dv.Name",
            Some(("status", &RowValue::Str("draft".into()))),
            Some(before_c),
        )
        .await
        .unwrap();
    assert_eq!(ids(&drafts_then), [b]);

    assert!(matches!(
        entities.list("dv.Name", Some(("nope", &RowValue::Null)), None).await,
        Err(EntityError::Invalid(m)) if m.contains("nope")
    ));
    assert!(matches!(
        entities.list("dv.Nope", None, None).await,
        Err(EntityError::UnknownType(_))
    ));
}

/// A caller without tokio (Devon's CLI): names keyed by themselves.
#[test]
fn a_caller_without_a_runtime_blocks() {
    let entities = BlockingEntities::new(unstarted()).unwrap();
    entities.install().unwrap();
    let id = natural_id("dv.Name", "parse_dsn");
    let doc = |op: &str, status: &str| {
        let ops = json!([{"op": op, "type": "dv.Name", "dat_id": id.to_string(),
                          "fields": {"name": "parse_dsn", "status": status}}]);
        UnitDocument::decode(json!({"v": 1, "ops": ops}).to_string().as_bytes()).unwrap()
    };
    entities.run(&doc("add", "draft")).unwrap();
    // the same name is the same entity: a second add is refused
    assert!(matches!(
        entities.run(&doc("add", "draft")),
        Err(EntityError::Exists(_))
    ));
    entities.run(&doc("update", "reviewed")).unwrap();

    let now = entities.get("dv.Name", id, None).unwrap().unwrap();
    assert_eq!(status(&now), &RowValue::Str("reviewed".into()));
    assert_eq!(entities.versions("dv.Name", id).unwrap().len(), 2);
    let reviewed = entities
        .list(
            "dv.Name",
            Some(("status", &RowValue::Str("reviewed".into()))),
            None,
        )
        .unwrap();
    assert_eq!(ids(&reviewed), [id]);
}

#[tokio::test]
async fn a_blocking_call_inside_a_runtime_is_refused() {
    let entities = BlockingEntities::new(unstarted()).unwrap();
    assert!(matches!(entities.install(), Err(EntityError::InRuntime)));
    let id = natural_id("dv.Name", "x");
    assert!(matches!(
        entities.get("dv.Name", id, None),
        Err(EntityError::InRuntime)
    ));
}
