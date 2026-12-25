//! Entity documents run against the compose stores: the repository rules
//! (exists, not found, preconditions, soft delete, valid time), a document as
//! one meta-transaction, two writers racing on one version, and one type whose
//! parts span PostgreSQL, ClickHouse, drevo and Iceberg.
//!
//! DSNs come from `RHIZODAT_TEST_*`, else `.env.test` (skipped with a hint
//! when nothing listens there).

#![cfg(all(
    feature = "postgres",
    feature = "clickhouse",
    feature = "drevo-bolt",
    feature = "iceberg"
))]

use std::sync::Arc;
use std::time::Duration;

use rhizodat_clickhouse::ClickHouseStore;
use rhizodat_core::clock::HybridLogicalClock;
use rhizodat_core::coordinator::Outcome;
use rhizodat_core::document::UnitDocument;
use rhizodat_core::identity::IdGenerator;
use rhizodat_core::journal::Journal;
use rhizodat_core::rows::RowValue;
use rhizodat_core::schema::EntitySchema;
use rhizodat_drevo::DrevoStore;
use rhizodat_postgres::{PostgresJournal, PostgresStore};
use rhizodat_units::entities::{Entities, Entity, EntityError, Options, PartStore};
use serde_json::{Value, json};
use uuid::Uuid;

fn suffix() -> String {
    IdGenerator::new().generate().unwrap().simple().to_string()[20..].to_owned()
}

fn id() -> Uuid {
    IdGenerator::new().generate().unwrap()
}

/// A PostgreSQL schema for one test, dropped after.
struct Pg {
    dsn: String,
    schema: String,
}

impl Pg {
    async fn new() -> Option<Self> {
        let dsn = rhizodat_testenv::dsn("RHIZODAT_TEST_PG_DSN")?;
        let schema = format!("entities_{}", suffix());
        PostgresStore::new(&dsn, "setup", None)
            .unwrap()
            .run_sql(&[format!("CREATE SCHEMA {schema}")])
            .await
            .unwrap();
        Some(Self { dsn, schema })
    }

    fn store(&self, name: &str) -> PartStore {
        PartStore::Postgres(Arc::new(
            PostgresStore::new(&self.dsn, name, Some(&self.schema)).unwrap(),
        ))
    }

    async fn journal(&self) -> Arc<dyn Journal> {
        let journal = PostgresJournal::open(&self.dsn, Some(&self.schema), "dat_journal")
            .await
            .unwrap();
        Arc::new(journal)
    }

    async fn drop(self) {
        PostgresStore::new(&self.dsn, "cleanup", None)
            .unwrap()
            .run_sql(&[format!("DROP SCHEMA {} CASCADE", self.schema)])
            .await
            .unwrap();
    }
}

macro_rules! pg {
    () => {
        match Pg::new().await {
            Some(pg) => pg,
            None => return,
        }
    };
}

/// The PostgreSQL-only types of the repository tests.
fn pg_schema(window_ms: i64) -> EntitySchema {
    let doc = json!({"v": 1, "types": [
        {"type": "crm.Customer", "valid_time": false, "soft_delete": null, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_customer", "fields": [
                {"name": "name", "type": "text"},
                {"name": "score", "type": "bigint"}]}]},
        {"type": "crm.Note", "valid_time": false, "soft_delete": {"window_ms": window_ms}, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_note", "fields": [
                {"name": "text", "type": "text"}]}]},
        {"type": "crm.Price", "valid_time": true, "soft_delete": null, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_price", "fields": [
                {"name": "amount", "type": "numeric"},
                {"name": "valid_from", "type": "timestamptz"},
                {"name": "valid_to", "type": "timestamptz"}]}]}]});
    EntitySchema::decode(doc.to_string().as_bytes()).unwrap()
}

async fn pg_entities(pg: &Pg, window_ms: i64) -> Entities {
    let entities = Entities::new(
        &pg_schema(window_ms),
        vec![pg.store("pg")],
        None,
        Arc::new(HybridLogicalClock::new()),
        Options::default(),
    )
    .unwrap();
    entities.install().await.unwrap();
    entities
}

fn doc(ops: &Value) -> UnitDocument {
    UnitDocument::decode(json!({"v": 1, "ops": ops}).to_string().as_bytes()).unwrap()
}

async fn run(entities: &Entities, ops: &Value) -> Result<i64, EntityError> {
    match entities.run(&doc(ops)).await? {
        Outcome::Committed { dat_tx_time, .. } => Ok(dat_tx_time.expect("something was written")),
        other @ Outcome::Pending { .. } => panic!("not committed: {other:?}"),
    }
}

async fn get(entities: &Entities, type_name: &str, dat_id: Uuid) -> Option<Entity> {
    entities.get(type_name, dat_id, None).await.unwrap()
}

fn field<'a>(entity: &'a Entity, name: &str) -> &'a RowValue {
    &entity.fields.iter().find(|(n, _)| n == name).unwrap().1
}

fn text(value: &str) -> RowValue {
    RowValue::Str(value.to_owned())
}

#[tokio::test]
async fn add_update_and_the_version_precondition() {
    let pg = pg!();
    let entities = pg_entities(&pg, 60_000).await;
    let ada = id();
    let first = run(
        &entities,
        &json!([{"op": "add", "type": "crm.Customer", "dat_id": ada.to_string(),
                 "fields": {"name": "Ada", "score": 1}}]),
    )
    .await
    .unwrap();
    let read = get(&entities, "crm.Customer", ada).await.unwrap();
    assert_eq!(read.dat_version, Some(first));
    assert_eq!(read.created, Some(first));
    assert_eq!(field(&read, "name"), &text("Ada"));
    assert_eq!(field(&read, "score"), &RowValue::Int(1));

    let update = |version: Option<i64>, score: i64| {
        json!([{"op": "update", "type": "crm.Customer", "dat_id": ada.to_string(),
                "fields": {"name": "Ada", "score": score}, "dat_version": version}])
    };
    let second = run(&entities, &update(Some(first), 2)).await.unwrap();
    let read = get(&entities, "crm.Customer", ada).await.unwrap();
    assert_eq!(
        (read.dat_version, read.created),
        (Some(second), Some(first))
    );

    // a write from the stale read is refused, and says what is current
    match run(&entities, &update(Some(first), 3)).await {
        Err(EntityError::Conflict(c)) => {
            assert_eq!((c.dat_id, c.expected, c.actual), (ada, first, Some(second)));
        }
        other => panic!("not a conflict: {other:?}"),
    }
    // without a version it is written unchecked
    run(&entities, &update(None, 4)).await.unwrap();
    let read = get(&entities, "crm.Customer", ada).await.unwrap();
    assert_eq!(field(&read, "score"), &RowValue::Int(4));
    // a field left out is null
    run(
        &entities,
        &json!([{"op": "save", "type": "crm.Customer", "dat_id": ada.to_string(), "fields": {"name": "A"}}]),
    )
    .await
    .unwrap();
    let read = get(&entities, "crm.Customer", ada).await.unwrap();
    assert_eq!(field(&read, "score"), &RowValue::Null);
    pg.drop().await;
}

#[tokio::test]
async fn exists_not_found_and_hard_delete() {
    let pg = pg!();
    let entities = pg_entities(&pg, 60_000).await;
    let ada = id().to_string();
    let add =
        json!([{"op": "add", "type": "crm.Customer", "dat_id": ada, "fields": {"name": "Ada"}}]);
    run(&entities, &add).await.unwrap();
    assert!(matches!(
        run(&entities, &add).await,
        Err(EntityError::Exists(_))
    ));

    let ghost = id().to_string();
    let update = json!([{"op": "update", "type": "crm.Customer", "dat_id": ghost, "fields": {}}]);
    assert!(matches!(
        run(&entities, &update).await,
        Err(EntityError::NotFound(_))
    ));
    // save of a new entity adds it
    run(
        &entities,
        &json!([{"op": "save", "type": "crm.Customer", "dat_id": ghost, "fields": {"name": "Bo"}}]),
    )
    .await
    .unwrap();

    // a version on a delete is a precondition too
    let delete = |version: i64| json!([{"op": "delete", "type": "crm.Customer", "dat_id": ada, "dat_version": version}]);
    assert!(matches!(
        run(&entities, &delete(1)).await,
        Err(EntityError::Conflict(_))
    ));
    let current = get(&entities, "crm.Customer", ada.parse().unwrap())
        .await
        .unwrap()
        .dat_version
        .unwrap();
    run(&entities, &delete(current)).await.unwrap();
    // a type without soft delete erases every version
    assert_eq!(
        get(&entities, "crm.Customer", ada.parse().unwrap()).await,
        None
    );
    let restore = json!([{"op": "restore", "type": "crm.Customer", "dat_id": ada}]);
    assert!(matches!(
        run(&entities, &restore).await,
        Err(EntityError::NotRestorable(_))
    ));
    pg.drop().await;
}

#[tokio::test]
async fn soft_delete_and_restore() {
    let pg = pg!();
    let entities = pg_entities(&pg, 60_000).await;
    let note = id();
    let n = note.to_string();
    run(
        &entities,
        &json!([{"op": "add", "type": "crm.Note", "dat_id": n, "fields": {"text": "hi"}}]),
    )
    .await
    .unwrap();
    let restore = json!([{"op": "restore", "type": "crm.Note", "dat_id": n}]);
    assert!(
        matches!(run(&entities, &restore).await, Err(EntityError::NotRestorable(m)) if m.contains("not deleted"))
    );

    let deleted_at = run(
        &entities,
        &json!([{"op": "delete", "type": "crm.Note", "dat_id": n}]),
    )
    .await
    .unwrap();
    let read = get(&entities, "crm.Note", note).await.unwrap();
    assert!(read.deleted);
    assert_eq!(read.dat_version, Some(deleted_at));
    assert_eq!(field(&read, "text"), &text("hi"));
    // hidden from writes: no update, no save, no second delete
    let save = json!([{"op": "save", "type": "crm.Note", "dat_id": n, "fields": {"text": "x"}}]);
    assert!(
        matches!(run(&entities, &save).await, Err(EntityError::Exists(m)) if m.contains("soft-deleted"))
    );
    let delete = json!([{"op": "delete", "type": "crm.Note", "dat_id": n}]);
    assert!(matches!(
        run(&entities, &delete).await,
        Err(EntityError::NotFound(_))
    ));

    run(&entities, &restore).await.unwrap();
    let read = get(&entities, "crm.Note", note).await.unwrap();
    assert!(!read.deleted);
    assert_eq!(field(&read, "text"), &text("hi"));
    pg.drop().await;
}

#[tokio::test]
async fn a_restore_after_the_window_is_refused() {
    let pg = pg!();
    let entities = pg_entities(&pg, 1).await;
    let n = id().to_string();
    run(
        &entities,
        &json!([{"op": "add", "type": "crm.Note", "dat_id": n, "fields": {"text": "hi"}},
                {"op": "delete", "type": "crm.Note", "dat_id": n}]),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let restore = json!([{"op": "restore", "type": "crm.Note", "dat_id": n}]);
    assert!(
        matches!(run(&entities, &restore).await, Err(EntityError::NotRestorable(m)) if m.contains("window"))
    );
    pg.drop().await;
}

#[tokio::test]
async fn valid_time_is_stored_and_checked() {
    let pg = pg!();
    let entities = pg_entities(&pg, 60_000).await;
    let price = id();
    let from = json!({"$": "datetime", "v": "2026-01-01T00:00:00+00:00"});
    run(
        &entities,
        &json!([{"op": "add", "type": "crm.Price", "dat_id": price.to_string(),
                 "fields": {"amount": {"$": "decimal", "v": "9.50"}, "valid_from": from}}]),
    )
    .await
    .unwrap();
    let read = get(&entities, "crm.Price", price).await.unwrap();
    assert_eq!(field(&read, "amount"), &RowValue::Decimal("9.50".into()));
    assert!(
        matches!(field(&read, "valid_from"), RowValue::DateTime(t) if t.starts_with("2026-01-01T00:00:00"))
    );
    assert_eq!(field(&read, "valid_to"), &RowValue::Null);

    let backwards = json!([{"op": "update", "type": "crm.Price", "dat_id": price.to_string(),
        "fields": {"valid_from": from, "valid_to": {"$": "datetime", "v": "2025-01-01T00:00:00+00:00"}}}]);
    assert!(
        matches!(run(&entities, &backwards).await, Err(EntityError::Invalid(m)) if m.contains("before valid_to"))
    );
    pg.drop().await;
}

#[tokio::test]
async fn a_document_is_one_meta_transaction() {
    let pg = pg!();
    let entities = pg_entities(&pg, 60_000).await;
    let (a, b) = (id(), id());
    run(
        &entities,
        &json!([{"op": "add", "type": "crm.Customer", "dat_id": b.to_string(), "fields": {"name": "B"}}]),
    )
    .await
    .unwrap();
    // the second op fails: the first is not written either
    let both = json!([
        {"op": "add", "type": "crm.Customer", "dat_id": a.to_string(), "fields": {"name": "A"}},
        {"op": "add", "type": "crm.Customer", "dat_id": b.to_string(), "fields": {"name": "B"}}]);
    assert!(matches!(
        run(&entities, &both).await,
        Err(EntityError::Exists(_))
    ));
    assert_eq!(get(&entities, "crm.Customer", a).await, None);

    // later ops see the earlier ones' writes
    let at = run(
        &entities,
        &json!([
            {"op": "add", "type": "crm.Customer", "dat_id": a.to_string(), "fields": {"name": "A", "score": 1}},
            {"op": "update", "type": "crm.Customer", "dat_id": a.to_string(), "fields": {"name": "A", "score": 2}},
            {"op": "add", "type": "crm.Note", "dat_id": b.to_string(), "fields": {"text": "x"}},
            {"op": "delete", "type": "crm.Note", "dat_id": b.to_string()}]),
    )
    .await
    .unwrap();
    let read = get(&entities, "crm.Customer", a).await.unwrap();
    assert_eq!(
        (field(&read, "score"), read.created),
        (&RowValue::Int(2), Some(at))
    );
    assert!(get(&entities, "crm.Note", b).await.unwrap().deleted);

    let unknown = json!([{"op": "add", "type": "crm.Nope", "dat_id": a.to_string(), "fields": {}}]);
    assert!(matches!(
        run(&entities, &unknown).await,
        Err(EntityError::UnknownType(t)) if t == "crm.Nope"
    ));
    let execute = json!([{"op": "execute", "store": "pg", "statement": "SELECT 1"}]);
    assert!(
        matches!(run(&entities, &execute).await, Err(EntityError::Invalid(m)) if m.contains("execute"))
    );
    pg.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_writers_of_one_version_one_wins() {
    let pg = pg!();
    let entities = Arc::new(pg_entities(&pg, 60_000).await);
    let ada = id();
    let first = run(
        &entities,
        &json!([{"op": "add", "type": "crm.Customer", "dat_id": ada.to_string(), "fields": {"score": 0}}]),
    )
    .await
    .unwrap();
    // both check version `first` before either commits; the lock lets one
    // through, the other reads the new version under it and fails
    let writers: Vec<_> = (1..=4)
        .map(|score| {
            let entities = entities.clone();
            tokio::spawn(async move {
                run(
                    &entities,
                    &json!([{"op": "update", "type": "crm.Customer", "dat_id": ada.to_string(),
                             "fields": {"score": score}, "dat_version": first}]),
                )
                .await
            })
        })
        .collect();
    let mut won = 0;
    for writer in writers {
        match writer.await.unwrap() {
            Ok(_) => won += 1,
            Err(EntityError::Conflict(c)) => assert_eq!(c.expected, first),
            Err(other) => panic!("{other}"),
        }
    }
    assert_eq!(won, 1);
    let history = PostgresStore::new(&pg.dsn, "count", Some(&pg.schema)).unwrap();
    let rows: i64 = history
        .connect()
        .await
        .unwrap()
        .query_one(
            &format!("SELECT count(*) FROM {}.crm_customer", pg.schema),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(rows, 2);
    pg.drop().await;
}

/// One type whose parts span PostgreSQL, ClickHouse, drevo and Iceberg
/// (`customer`, `placed`, `status`, `total`), installed; `None` when a store
/// is not running.
async fn four_stores(pg: &Pg) -> Option<(Entities, String)> {
    let (Some(ch), Some(bolt), Some(rest)) = (
        rhizodat_testenv::dsn("RHIZODAT_TEST_CLICKHOUSE_DSN"),
        rhizodat_testenv::dsn("RHIZODAT_TEST_DREVO_BOLT"),
        rhizodat_testenv::dsn("RHIZODAT_TEST_ICEBERG_REST_DSN"),
    ) else {
        return None;
    };
    let s = suffix();
    let type_name = format!("t{s}.Order");
    let table = format!("t{s}_order");
    let schema = json!({"v": 1, "types": [{"type": type_name, "valid_time": false,
        "soft_delete": {"window_ms": null}, "parts": [
        {"store": "pg", "kind": "postgres", "table": table, "fields": [{"name": "customer", "type": "text"}]},
        {"store": "events", "kind": "clickhouse", "table": table, "fields": [
            {"name": "placed", "type": "DateTime64(6, 'UTC')"}]},
        {"store": "graph", "kind": "drevo", "table": table, "fields": [
            {"name": "status", "type": "native"}]},
        {"store": "lake", "kind": "iceberg", "table": format!("dat.{table}"), "fields": [
            {"name": "total", "type": "double"}]}]}]});
    let schema = EntitySchema::decode(schema.to_string().as_bytes()).unwrap();
    let stores = vec![
        pg.store("pg"),
        PartStore::ClickHouse(Arc::new(ClickHouseStore::new(&ch, "events").unwrap())),
        PartStore::Drevo(Arc::new(DrevoStore::new(&bolt, "graph").unwrap())),
        PartStore::Iceberg {
            dsn: rest.into(),
            name: "lake".into(),
        },
    ];
    if let PartStore::ClickHouse(c) = &stores[1] {
        c.install().await.unwrap();
    }
    let entities = Entities::new(
        &schema,
        stores,
        Some(pg.journal().await),
        Arc::new(HybridLogicalClock::new()),
        Options::default(),
    )
    .unwrap();
    entities.install().await.unwrap();
    Some((entities, type_name))
}

#[tokio::test]
async fn one_type_over_four_stores() {
    let pg = pg!();
    let Some((entities, type_name)) = four_stores(&pg).await else {
        pg.drop().await;
        return;
    };

    let order = id();
    let o = order.to_string();
    let first = run(
        &entities,
        &json!([{"op": "add", "type": type_name, "dat_id": o, "fields": {
            "customer": "Ada", "placed": {"$": "datetime", "v": "2026-12-10T09:30:00+00:00"},
            "status": "new", "total": 12.5}}]),
    )
    .await
    .unwrap();
    let read = get(&entities, &type_name, order).await.unwrap();
    assert_eq!(read.dat_version, Some(first));
    assert_eq!(field(&read, "customer"), &text("Ada"));
    assert_eq!(field(&read, "status"), &text("new"));
    assert_eq!(field(&read, "total"), &RowValue::Float(12.5));
    assert!(
        matches!(field(&read, "placed"), RowValue::DateTime(t) if t.starts_with("2026-12-10T09:30:00"))
    );

    run(
        &entities,
        &json!([{"op": "update", "type": type_name, "dat_id": o, "dat_version": first, "fields": {
            "customer": "Ada", "status": "paid", "total": 12.5}}]),
    )
    .await
    .unwrap();
    let read = get(&entities, &type_name, order).await.unwrap();
    assert_eq!(field(&read, "status"), &text("paid"));
    assert_eq!(field(&read, "placed"), &RowValue::Null);
    // as known at the first version
    let then = entities
        .get(&type_name, order, Some(first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(field(&then, "status"), &text("new"));

    run(
        &entities,
        &json!([{"op": "delete", "type": type_name, "dat_id": o}]),
    )
    .await
    .unwrap();
    assert!(get(&entities, &type_name, order).await.unwrap().deleted);
    run(
        &entities,
        &json!([{"op": "restore", "type": type_name, "dat_id": o}]),
    )
    .await
    .unwrap();
    assert!(!get(&entities, &type_name, order).await.unwrap().deleted);

    pg.drop().await;
}

#[tokio::test]
async fn versions_and_lists_over_four_stores() {
    let pg = pg!();
    let Some((entities, type_name)) = four_stores(&pg).await else {
        pg.drop().await;
        return;
    };
    let order = id();
    let o = order.to_string();
    let first = run(
        &entities,
        &json!([{"op": "add", "type": type_name, "dat_id": o, "fields": {
            "customer": "Ada", "status": "new", "total": 12.5}}]),
    )
    .await
    .unwrap();
    for ops in [
        json!([{"op": "update", "type": type_name, "dat_id": o, "fields": {
            "customer": "Ada", "status": "paid", "total": 12.5}}]),
        json!([{"op": "delete", "type": type_name, "dat_id": o}]),
        json!([{"op": "restore", "type": type_name, "dat_id": o}]),
    ] {
        run(&entities, &ops).await.unwrap();
    }

    // every version, each assembled from the four stores' parts of one meta-transaction
    let versions = entities.versions(&type_name, order).await.unwrap();
    assert_eq!(
        versions
            .iter()
            .map(|v| (field(v, "status").clone(), v.deleted))
            .collect::<Vec<_>>(),
        [
            (text("new"), false),
            (text("paid"), false),
            (text("paid"), true),
            (text("paid"), false)
        ]
    );
    assert_eq!(versions[0].dat_version, Some(first));
    assert_eq!(
        versions.last(),
        Some(&get(&entities, &type_name, order).await.unwrap())
    );

    // the current entities, filtered on a field of another store's part
    let other = id();
    run(
        &entities,
        &json!([{"op": "add", "type": type_name, "dat_id": other.to_string(), "fields": {
            "customer": "Bo", "status": "new", "total": 3.0}}]),
    )
    .await
    .unwrap();
    let all = entities.list(&type_name, None, None).await.unwrap();
    let mut ids = vec![order, other];
    ids.sort();
    assert_eq!(all.iter().map(|e| e.dat_id).collect::<Vec<_>>(), ids);
    let paid = entities
        .list(&type_name, Some(("status", &text("paid"))), None)
        .await
        .unwrap();
    assert_eq!(paid.iter().map(|e| e.dat_id).collect::<Vec<_>>(), [order]);
    let bo = entities
        .list(&type_name, Some(("total", &RowValue::Float(3.0))), None)
        .await
        .unwrap();
    assert_eq!(bo.iter().map(|e| e.dat_id).collect::<Vec<_>>(), [other]);
    pg.drop().await;
}
