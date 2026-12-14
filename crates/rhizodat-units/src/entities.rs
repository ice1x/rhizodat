//! Entity repositories driven by data: the entity schema file names the types,
//! a Unit of Work document the writes.
//!
//! This is the repository logic of the Python reference
//! (`rhizodat.core.repository`) and its Go port, for a process that has no
//! application classes (the server): `add`, `update`, `save`, `delete`
//! (erasing, or a soft delete within the type's window), `restore`, valid
//! time, and the version precondition with the per-store lock
//! (`docs/development/server.md`). Every part of an entity lives in the store
//! the schema names, in the layout both facades use, so an entity written here
//! reads back in Python and Go and the other way round.
//!
//! [`Entities::run`] runs one [`UnitDocument`] as one meta-transaction: each
//! operation reads what it needs (committed versions and the document's own
//! earlier writes), buffers its parts, then the core commits every store
//! together. A retryable abort (a serialization failure, a drevo conflict, a
//! journal conflict) runs the document again, up to the attempts; a version
//! conflict does not, since the same document would be stale again.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use rhizodat_clickhouse::ClickHouseStore;
use rhizodat_clickhouse::parts::{ChColumn, ClickHousePartSpec, ClickHouseParts};
use rhizodat_core::clock::{HlcTimestamp, HybridLogicalClock};
use rhizodat_core::coordinator::{CommitError, Outcome};
use rhizodat_core::document::{Op, UnitDocument, WriteKind};
use rhizodat_core::identity::IdGenerator;
use rhizodat_core::journal::Journal;
use rhizodat_core::rows::RowValue;
use rhizodat_core::schema::{EntitySchema, SchemaType, StoreKind};
use rhizodat_core::store::{BoxError, Participant, Participants, VersionConflict};
use rhizodat_drevo::DrevoStore;
use rhizodat_drevo::parts::{DrevoPartSpec, DrevoParts, FieldKind as DrevoKind};
use rhizodat_iceberg::IcebergBatches;
use rhizodat_iceberg::parts::{FieldKind as IcebergKind, IcebergPartSpec, IcebergParts};
use rhizodat_postgres::parts::{ColumnType, PartSpec, PostgresParts};
use rhizodat_postgres::{PostgresRows, PostgresStore};
use uuid::Uuid;

use crate::{
    ClickHousePending, DrevoPending, IcebergLake, IcebergPending, NativeStore, PostgresPending,
    UnitError, commit,
};

/// The valid-time fields, last in every part of a valid-time type.
const VALIDITY: [&str; 2] = ["valid_from", "valid_to"];

/// How many times a document runs while its commit aborts retryably.
pub const DEFAULT_ATTEMPTS: u32 = 3;

/// The soft-delete window of a type that does not set its own (30 days, the
/// Python facade's default).
pub const DEFAULT_WINDOW_MS: i64 = 30 * 24 * 3600 * 1000;

/// How many times a read retries when the parts show different versions.
const CONSISTENT_READS: usize = 5;

/// Why entities could not be set up, read or written.
#[derive(Debug)]
pub enum EntityError {
    /// The schema does not fit the stores (a missing store, a kind mismatch,
    /// a part the store refuses).
    Schema(String),
    /// An operation that cannot run as given: an unknown type or field, a bad
    /// valid-time period or vector, an operation this runner does not take.
    Invalid(String),
    /// `add` of an entity that has versions, or `save` over a soft delete.
    Exists(String),
    /// A write to an entity with no live version.
    NotFound(String),
    /// `restore` of an entity that is not soft-deleted, or left its window.
    NotRestorable(String),
    /// The write was based on a version that is no longer the latest; read
    /// again and resend. Not retried.
    Conflict(VersionConflict),
    /// A store could not be read (or a part installed).
    Store(BoxError),
    /// The commit did not happen (or its outcome is unknown: in doubt).
    Commit(UnitError),
}

impl fmt::Display for EntityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Schema(m) => write!(f, "schema: {m}"),
            Self::Invalid(m) => write!(f, "invalid: {m}"),
            Self::Exists(m) => write!(f, "entity exists: {m}"),
            Self::NotFound(m) => write!(f, "entity not found: {m}"),
            Self::NotRestorable(m) => write!(f, "not restorable: {m}"),
            Self::Conflict(c) => write!(f, "{c}"),
            Self::Store(e) => write!(f, "store: {e}"),
            Self::Commit(UnitError::Connect(c)) => write!(f, "connect: {}", c.error),
            Self::Commit(UnitError::Commit(e)) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for EntityError {}

fn store_error(e: impl Into<BoxError>) -> EntityError {
    EntityError::Store(e.into())
}

/// A store that holds entity parts, by its name.
#[derive(Clone)]
pub enum PartStore {
    /// A PostgreSQL store.
    Postgres(Arc<PostgresStore>),
    /// A ClickHouse store.
    ClickHouse(Arc<ClickHouseStore>),
    /// A drevo store.
    Drevo(Arc<DrevoStore>),
    /// An Iceberg catalog (connected once per Unit of Work, inside its runtime).
    Iceberg {
        /// The catalog DSN.
        dsn: Arc<str>,
        /// The store name.
        name: Arc<str>,
    },
}

impl PartStore {
    /// The store's name, the one the schema's parts refer to.
    #[must_use]
    pub fn name(&self) -> String {
        match self {
            Self::Postgres(s) => s.name().to_owned(),
            Self::ClickHouse(s) => s.name().to_owned(),
            Self::Drevo(s) => s.name().to_owned(),
            Self::Iceberg { name, .. } => name.to_string(),
        }
    }

    fn kind(&self) -> StoreKind {
        match self {
            Self::Postgres(_) => StoreKind::Postgres,
            Self::ClickHouse(_) => StoreKind::ClickHouse,
            Self::Drevo(_) => StoreKind::Drevo,
            Self::Iceberg { .. } => StoreKind::Iceberg,
        }
    }
}

/// A part's spec in its store's terms.
#[derive(Clone, Debug)]
enum Spec {
    Postgres(PartSpec),
    ClickHouse(ClickHousePartSpec),
    Drevo(DrevoPartSpec),
    Iceberg(IcebergPartSpec),
}

/// One store's share of one entity type.
#[derive(Clone, Debug)]
struct Part {
    store: String,
    table: String,
    spec: Spec,
    /// The field names, in order (the validity fields last, when any).
    fields: Vec<String>,
}

fn spec_of(type_name: &str, part: &rhizodat_core::schema::SchemaPart) -> Result<Spec, String> {
    let fields = part.fields.iter();
    Ok(match part.kind {
        StoreKind::Postgres => Spec::Postgres(
            PartSpec::new(
                type_name,
                &part.table,
                fields
                    .map(|f| Ok((f.name.clone(), f.field_type.parse::<ColumnType>()?)))
                    .collect::<Result<_, rhizodat_postgres::ConfigError>>()
                    .map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?,
        ),
        StoreKind::ClickHouse => Spec::ClickHouse(
            ClickHousePartSpec::new(
                type_name,
                &part.table,
                fields
                    .map(|f| Ok((f.name.clone(), f.field_type.parse::<ChColumn>()?)))
                    .collect::<Result<_, rhizodat_clickhouse::ClickHouseError>>()
                    .map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?,
        ),
        StoreKind::Drevo => Spec::Drevo(
            DrevoPartSpec::new(
                type_name,
                &part.table,
                fields
                    .map(|f| {
                        Ok((
                            f.name.clone(),
                            f.field_type.parse::<DrevoKind>()?,
                            f.ref_type.is_some(),
                        ))
                    })
                    .collect::<Result<_, rhizodat_drevo::ConfigError>>()
                    .map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?,
        ),
        StoreKind::Iceberg => Spec::Iceberg(
            IcebergPartSpec::new(
                type_name,
                &part.table,
                fields
                    .map(|f| Ok((f.name.clone(), f.field_type.parse::<IcebergKind>()?)))
                    .collect::<Result<_, rhizodat_iceberg::IcebergError>>()
                    .map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?,
        ),
    })
}

/// One entity type, as the runner uses it.
#[derive(Clone, Debug)]
struct EntityType {
    name: String,
    parts: Vec<Part>,
    valid_time: bool,
    /// The soft-delete window in milliseconds; `None`: a delete erases.
    soft_window_ms: Option<i64>,
    /// Each field's part (the validity fields are in every part).
    owner: BTreeMap<String, usize>,
    /// Each vector field's dimensions.
    vectors: BTreeMap<String, i64>,
}

impl EntityType {
    fn new(t: &SchemaType, default_window_ms: i64) -> Result<Self, String> {
        let mut parts = Vec::with_capacity(t.parts.len());
        let mut owner = BTreeMap::new();
        let mut vectors = BTreeMap::new();
        for (i, p) in t.parts.iter().enumerate() {
            for f in &p.fields {
                if !(t.valid_time && VALIDITY.contains(&f.name.as_str())) {
                    owner.insert(f.name.clone(), i);
                }
                if let Some(d) = f.vector {
                    vectors.insert(f.name.clone(), d);
                }
            }
            parts.push(Part {
                store: p.store.clone(),
                table: p.table.clone(),
                spec: spec_of(&t.type_name, p)?,
                fields: p.fields.iter().map(|f| f.name.clone()).collect(),
            });
        }
        Ok(Self {
            name: t.type_name.clone(),
            parts,
            valid_time: t.valid_time,
            soft_window_ms: t
                .soft_delete
                .then(|| t.soft_delete_window_ms.unwrap_or(default_window_ms)),
            owner,
            vectors,
        })
    }

    /// A write's fields by part, checked: every field the type's, a vector
    /// of its dimensions, a valid period.
    fn split(
        &self,
        fields: &[(String, RowValue)],
    ) -> Result<Vec<Vec<(String, RowValue)>>, EntityError> {
        let mut out = vec![Vec::new(); self.parts.len()];
        for (name, value) in fields {
            if self.valid_time && VALIDITY.contains(&name.as_str()) {
                continue;
            }
            let Some(&part) = self.owner.get(name) else {
                return Err(EntityError::Invalid(format!(
                    "{}: unknown field {name:?}",
                    self.name
                )));
            };
            if let Some(&dimensions) = self.vectors.get(name) {
                check_vector(&self.name, name, value, dimensions)?;
            }
            out[part].push((name.clone(), value.clone()));
        }
        if self.valid_time {
            let period = self.period(fields)?;
            for part in &mut out {
                part.extend(period.iter().cloned());
            }
        }
        Ok(out)
    }

    /// The valid-time period among `fields`, checked: each end null or a time
    /// with an offset, the start before the end.
    fn period(
        &self,
        fields: &[(String, RowValue)],
    ) -> Result<Vec<(String, RowValue)>, EntityError> {
        let mut ends = Vec::with_capacity(2);
        for name in VALIDITY {
            let value = fields
                .iter()
                .find(|(n, _)| n == name)
                .map_or(RowValue::Null, |(_, v)| v.clone());
            let at = match &value {
                RowValue::Null => None,
                RowValue::DateTime(text) => {
                    Some(chrono::DateTime::parse_from_rfc3339(text).map_err(|_| {
                        EntityError::Invalid(format!(
                            "{}.{name} needs a time with a time zone (e.g. UTC), got {text:?}",
                            self.name
                        ))
                    })?)
                }
                other => {
                    return Err(EntityError::Invalid(format!(
                        "{}.{name} is a time, not {other:?}",
                        self.name
                    )));
                }
            };
            ends.push(at);
        }
        if let (Some(start), Some(end)) = (ends[0], ends[1])
            && start >= end
        {
            return Err(EntityError::Invalid(format!(
                "{}: valid_from must be before valid_to",
                self.name
            )));
        }
        Ok(VALIDITY
            .iter()
            .map(|name| {
                let value = fields
                    .iter()
                    .find(|(n, _)| n == name)
                    .map_or(RowValue::Null, |(_, v)| v.clone());
                ((*name).to_owned(), value)
            })
            .collect())
    }

    /// A snapshot's values by part, to write them again.
    fn values(&self, snap: &[Version]) -> Vec<Vec<(String, RowValue)>> {
        self.parts
            .iter()
            .zip(snap)
            .map(|(part, v)| {
                part.fields
                    .iter()
                    .cloned()
                    .zip(v.values.iter().cloned())
                    .collect()
            })
            .collect()
    }
}

fn check_vector(
    type_name: &str,
    field: &str,
    value: &RowValue,
    dimensions: i64,
) -> Result<(), EntityError> {
    let ok = match value {
        RowValue::Null => true,
        RowValue::List(items) => {
            i64::try_from(items.len()).is_ok_and(|n| n == dimensions)
                && items.iter().all(|v| {
                    matches!(v, RowValue::Float(x) if x.is_finite())
                        || matches!(v, RowValue::Int(_))
                })
        }
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(EntityError::Invalid(format!(
            "{type_name}.{field} is a vector of {dimensions} finite numbers"
        )))
    }
}

/// One part's version: committed (`dat_tx_time` set) or this Unit of Work's own.
#[derive(Clone, Debug, PartialEq)]
struct Version {
    dat_txn: Option<Uuid>,
    dat_tx_time: Option<i64>,
    created: Option<i64>,
    deleted: bool,
    values: Vec<RowValue>,
}

macro_rules! committed {
    ($v:expr) => {
        Version {
            dat_txn: Some($v.dat_txn),
            dat_tx_time: $v.dat_tx_time,
            created: $v.created,
            deleted: $v.deleted,
            values: $v.values,
        }
    };
}

macro_rules! pending {
    ($v:expr) => {
        Version {
            dat_txn: None,
            dat_tx_time: None,
            created: $v.created,
            deleted: $v.deleted,
            values: $v.values.clone(),
        }
    };
}

/// An entity as read: its latest committed version.
#[derive(Clone, Debug, PartialEq)]
pub struct Entity {
    /// The entity.
    pub dat_id: Uuid,
    /// The version (its `dat_tx_time`): the precondition of a later write.
    pub dat_version: Option<i64>,
    /// The time of its first version.
    pub created: Option<i64>,
    /// Whether this version is a soft delete.
    pub deleted: bool,
    /// Every field's value, part by part (the validity fields once).
    pub fields: Vec<(String, RowValue)>,
}

/// How a runner commits.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// The soft-delete window of types that do not set their own.
    pub default_window_ms: i64,
    /// How many times a document runs while it aborts retryably.
    pub attempts: u32,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            default_window_ms: DEFAULT_WINDOW_MS,
            attempts: DEFAULT_ATTEMPTS,
        }
    }
}

/// The entity types of a schema over their stores: reads, and documents run
/// as meta-transactions.
pub struct Entities {
    types: BTreeMap<String, EntityType>,
    stores: BTreeMap<String, PartStore>,
    journal: Option<Arc<dyn Journal>>,
    clock: Arc<HybridLogicalClock>,
    ids: IdGenerator,
    attempts: u32,
}

impl Entities {
    /// The types of `schema` over `stores`; `journal` commits a Unit of Work
    /// that spans stores (one store commits without it).
    ///
    /// # Errors
    ///
    /// [`EntityError::Schema`] when a part's store is not among `stores`, is of
    /// another kind, or refuses the part's spec; two stores with one name.
    pub fn new(
        schema: &EntitySchema,
        stores: Vec<PartStore>,
        journal: Option<Arc<dyn Journal>>,
        clock: Arc<HybridLogicalClock>,
        options: Options,
    ) -> Result<Self, EntityError> {
        let mut by_name = BTreeMap::new();
        for store in stores {
            let name = store.name();
            if by_name.insert(name.clone(), store).is_some() {
                return Err(EntityError::Schema(format!(
                    "two stores are named {name:?}"
                )));
            }
        }
        let mut types = BTreeMap::new();
        for t in &schema.types {
            for p in &t.parts {
                let Some(store) = by_name.get(&p.store) else {
                    return Err(EntityError::Schema(format!(
                        "{}: no store {:?}",
                        t.type_name, p.store
                    )));
                };
                if store.kind() != p.kind {
                    return Err(EntityError::Schema(format!(
                        "{}: store {:?} is {}, the schema says {}",
                        t.type_name,
                        p.store,
                        store.kind().name(),
                        p.kind.name()
                    )));
                }
            }
            let kind =
                EntityType::new(t, options.default_window_ms).map_err(EntityError::Schema)?;
            types.insert(t.type_name.clone(), kind);
        }
        Ok(Self {
            types,
            stores: by_name,
            journal,
            clock,
            ids: IdGenerator::new(),
            attempts: options.attempts.max(1),
        })
    }

    fn type_of(&self, type_name: &str) -> Result<&EntityType, EntityError> {
        self.types
            .get(type_name)
            .ok_or_else(|| EntityError::Invalid(format!("unknown entity type {type_name:?}")))
    }

    /// Create every part's table (drevo: index) if missing. Idempotent.
    ///
    /// # Errors
    ///
    /// [`EntityError::Store`] with the store's error.
    pub async fn install(&self) -> Result<(), EntityError> {
        let mut lakes = Lakes::default();
        for t in self.types.values() {
            for part in &t.parts {
                match (&self.stores[&part.store], &part.spec) {
                    (PartStore::Postgres(s), Spec::Postgres(spec)) => {
                        s.install_part(spec).await.map_err(store_error)?;
                    }
                    (PartStore::ClickHouse(s), Spec::ClickHouse(spec)) => {
                        s.install_part(spec).await.map_err(store_error)?;
                    }
                    (PartStore::Drevo(s), Spec::Drevo(spec)) => {
                        s.install_part(spec).await.map_err(EntityError::Store)?;
                    }
                    (store @ PartStore::Iceberg { .. }, Spec::Iceberg(spec)) => {
                        let lake = lakes
                            .of(&part.store, store)
                            .connect()
                            .await
                            .map_err(EntityError::Store)?;
                        lake.install_part(spec).await.map_err(EntityError::Store)?;
                    }
                    _ => unreachable!("a part's spec is its store's kind"),
                }
            }
        }
        Ok(())
    }

    /// The latest version of an entity known at `known_at` (any, if `None`),
    /// soft deletes included (see [`Entity::deleted`]); `None` when it has none.
    ///
    /// # Errors
    ///
    /// [`EntityError::Invalid`] for an unknown type; [`EntityError::Store`].
    pub async fn get(
        &self,
        type_name: &str,
        dat_id: Uuid,
        known_at: Option<i64>,
    ) -> Result<Option<Entity>, EntityError> {
        let t = self.type_of(type_name)?;
        let mut lakes = Lakes::default();
        let mut known_at = known_at;
        // Stores finish a meta-transaction one after another, so a part may
        // show a newer version than another: read again at the oldest of the
        // latest times until every part agrees.
        for _ in 0..CONSISTENT_READS {
            let mut snap = Vec::with_capacity(t.parts.len());
            for part in &t.parts {
                match self.read(&mut lakes, part, dat_id, known_at).await? {
                    Some(v) => snap.push(v),
                    None => return Ok(None),
                }
            }
            if snap.iter().all(|v| v.dat_txn == snap[0].dat_txn) {
                return Ok(Some(assemble(t, dat_id, &snap)));
            }
            known_at = snap.iter().filter_map(|v| v.dat_tx_time).min();
        }
        Ok(None)
    }

    async fn read(
        &self,
        lakes: &mut Lakes,
        part: &Part,
        dat_id: Uuid,
        known_at: Option<i64>,
    ) -> Result<Option<Version>, EntityError> {
        Ok(match (&self.stores[&part.store], &part.spec) {
            (PartStore::Postgres(s), Spec::Postgres(spec)) => s
                .read_part(spec, dat_id, known_at)
                .await
                .map_err(EntityError::Store)?
                .map(|v| committed!(v)),
            (PartStore::ClickHouse(s), Spec::ClickHouse(spec)) => s
                .read_part(spec, dat_id, known_at)
                .await
                .map_err(EntityError::Store)?
                .map(|v| committed!(v)),
            (PartStore::Drevo(s), Spec::Drevo(spec)) => s
                .read_part(spec, dat_id, known_at)
                .await
                .map_err(EntityError::Store)?
                .map(|v| committed!(v)),
            (store @ PartStore::Iceberg { .. }, Spec::Iceberg(spec)) => lakes
                .of(&part.store, store)
                .connect()
                .await
                .map_err(EntityError::Store)?
                .read_part(spec, dat_id, known_at)
                .await
                .map_err(EntityError::Store)?
                .map(|v| committed!(v)),
            _ => unreachable!("a part's spec is its store's kind"),
        })
    }

    /// Run `doc` as one meta-transaction, again while it aborts retryably.
    ///
    /// # Errors
    ///
    /// The first operation's refusal ([`EntityError::Invalid`], `Exists`,
    /// `NotFound`, `NotRestorable`, `Conflict`), a store's read error, or the
    /// commit's ([`EntityError::Conflict`] for a precondition that failed under
    /// the lock, [`EntityError::Commit`] otherwise).
    pub async fn run(&self, doc: &UnitDocument) -> Result<Outcome, EntityError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut unit = Unit::new(self);
            for op in &doc.ops {
                unit.apply(op).await?;
            }
            let stores = unit.natives();
            let dat_txn = self
                .ids
                .generate()
                .map_err(|e| EntityError::Store(e.to_string().into()))?;
            match commit(self.journal.clone(), self.clock.clone(), dat_txn, &stores).await {
                Ok(outcome) => return Ok(outcome),
                Err(UnitError::Commit(CommitError::Aborted { cause, .. }))
                    if cause.downcast_ref::<VersionConflict>().is_some() =>
                {
                    let conflict = cause
                        .downcast_ref::<VersionConflict>()
                        .cloned()
                        .unwrap_or_else(|| unreachable!("checked above"));
                    return Err(EntityError::Conflict(conflict));
                }
                Err(
                    UnitError::Connect(crate::ConnectError {
                        retryable: true, ..
                    })
                    | UnitError::Commit(CommitError::Aborted {
                        retryable: true, ..
                    }),
                ) if attempt < self.attempts => {
                    tokio::time::sleep(Duration::from_millis(20 << attempt.min(6))).await;
                }
                Err(e) => return Err(EntityError::Commit(e)),
            }
        }
    }

    /// The participant of every store, by name: what recovery finishes or
    /// aborts a meta-transaction's branches through.
    #[must_use]
    pub fn participants(&self) -> Participants {
        self.stores
            .iter()
            .map(|(name, store)| -> (String, Arc<dyn Participant>) {
                let participant: Arc<dyn Participant> = match store {
                    PartStore::Postgres(s) => s.participant(),
                    PartStore::ClickHouse(s) => s.participant(),
                    PartStore::Drevo(s) => s.participant(),
                    PartStore::Iceberg { dsn, name } => IcebergPending {
                        lake: IcebergLake::new(dsn.clone(), name.clone()),
                        batches: IcebergBatches::new(),
                        parts: IcebergParts::new(),
                    }
                    .participant(),
                };
                (name.clone(), participant)
            })
            .collect()
    }

    /// The names of the stores.
    pub fn store_names(&self) -> impl Iterator<Item = &str> {
        self.stores.keys().map(String::as_str)
    }

    fn now(&self) -> Result<i64, EntityError> {
        self.clock
            .now()
            .map(HlcTimestamp::encode)
            .map_err(|e| EntityError::Store(e.to_string().into()))
    }
}

fn assemble(t: &EntityType, dat_id: Uuid, snap: &[Version]) -> Entity {
    let mut fields = Vec::new();
    for (i, (part, v)) in t.parts.iter().zip(snap).enumerate() {
        for (name, value) in part.fields.iter().zip(&v.values) {
            let validity = t.valid_time && VALIDITY.contains(&name.as_str());
            if !validity || i == 0 {
                fields.push((name.clone(), value.clone()));
            }
        }
    }
    let first = &snap[0];
    Entity {
        dat_id,
        dat_version: first.dat_tx_time,
        created: first.created,
        deleted: first.deleted,
        fields,
    }
}

/// The Iceberg catalogs of one Unit of Work (or one read), connected on first use.
#[derive(Default)]
struct Lakes(BTreeMap<String, IcebergLake>);

impl Lakes {
    fn of(&mut self, name: &str, store: &PartStore) -> &IcebergLake {
        let PartStore::Iceberg { dsn, name: n } = store else {
            unreachable!("only an Iceberg store has a lake")
        };
        self.0
            .entry(name.to_owned())
            .or_insert_with(|| IcebergLake::new(dsn.clone(), n.clone()))
    }
}

/// A part this Unit of Work touched.
enum Own {
    /// It wrote this version last.
    Written(Version),
    /// It erased the part last.
    Erased,
}

/// One store's buffered parts.
enum Buffer {
    Postgres(PostgresParts),
    ClickHouse(ClickHouseParts),
    Drevo(DrevoParts),
    Iceberg(IcebergParts),
}

/// One run of a document: its buffered parts and what it checked and locked.
struct Unit<'a> {
    entities: &'a Entities,
    buffers: BTreeMap<String, Buffer>,
    lakes: Lakes,
    checked: BTreeSet<(String, Uuid)>,
    locked: BTreeSet<(String, Uuid)>,
}

impl<'a> Unit<'a> {
    fn new(entities: &'a Entities) -> Self {
        Self {
            entities,
            buffers: BTreeMap::new(),
            lakes: Lakes::default(),
            checked: BTreeSet::new(),
            locked: BTreeSet::new(),
        }
    }

    async fn apply(&mut self, op: &Op) -> Result<(), EntityError> {
        match op {
            Op::Write {
                kind,
                type_name,
                dat_id,
                fields,
                dat_version,
            } => {
                let t = self.entities.type_of(type_name)?;
                let parts = t.split(fields)?;
                match kind {
                    WriteKind::Add => self.add(t, *dat_id, parts).await,
                    WriteKind::Update => self.update(t, *dat_id, parts, *dat_version).await,
                    WriteKind::Save => self.save(t, *dat_id, parts, *dat_version).await,
                }
            }
            Op::Delete {
                type_name,
                dat_id,
                dat_version,
            } => {
                let t = self.entities.type_of(type_name)?;
                self.delete(t, *dat_id, *dat_version).await
            }
            Op::Restore { type_name, dat_id } => {
                let t = self.entities.type_of(type_name)?;
                self.restore(t, *dat_id).await
            }
            Op::Execute { store, .. } => Err(EntityError::Invalid(format!(
                "execute on {store:?}: native statements are not run by the entity runner"
            ))),
        }
    }

    async fn add(
        &mut self,
        t: &EntityType,
        id: Uuid,
        parts: Vec<Vec<(String, RowValue)>>,
    ) -> Result<(), EntityError> {
        if self.latest(t, id).await?.is_some() {
            return Err(EntityError::Exists(format!(
                "{} {id} already exists",
                t.name
            )));
        }
        self.write(t, id, &parts, None, false)
    }

    async fn update(
        &mut self,
        t: &EntityType,
        id: Uuid,
        parts: Vec<Vec<(String, RowValue)>>,
        expected: Option<i64>,
    ) -> Result<(), EntityError> {
        self.check(t, id, expected).await?;
        let snap = self.live(t, id).await?;
        self.write(t, id, &parts, snap[0].created, false)
    }

    async fn save(
        &mut self,
        t: &EntityType,
        id: Uuid,
        parts: Vec<Vec<(String, RowValue)>>,
        expected: Option<i64>,
    ) -> Result<(), EntityError> {
        self.check(t, id, expected).await?;
        let snap = self.latest(t, id).await?;
        let created = match &snap {
            Some(s) if s[0].deleted => {
                return Err(EntityError::Exists(format!(
                    "{} {id} is soft-deleted: restore it first",
                    t.name
                )));
            }
            Some(s) => s[0].created,
            None => None,
        };
        self.write(t, id, &parts, created, false)
    }

    async fn delete(
        &mut self,
        t: &EntityType,
        id: Uuid,
        expected: Option<i64>,
    ) -> Result<(), EntityError> {
        self.check(t, id, expected).await?;
        let snap = self.live(t, id).await?;
        if t.soft_window_ms.is_some() {
            self.write(t, id, &t.values(&snap), snap[0].created, true)
        } else {
            self.erase(t, id);
            Ok(())
        }
    }

    async fn restore(&mut self, t: &EntityType, id: Uuid) -> Result<(), EntityError> {
        let name = format!("{} {id}", t.name);
        let Some(window_ms) = t.soft_window_ms else {
            return Err(EntityError::NotRestorable(format!(
                "{name}: the type has no soft delete; a delete erases it"
            )));
        };
        let Some(snap) = self.latest(t, id).await? else {
            return Err(EntityError::NotRestorable(format!(
                "{name} does not exist (or was purged)"
            )));
        };
        let v = &snap[0];
        if !v.deleted {
            return Err(EntityError::NotRestorable(format!("{name} is not deleted")));
        }
        if let Some(at) = v.dat_tx_time {
            let window = window_ms.saturating_mul(1 << 16);
            if self.entities.now()?.saturating_sub(at) > window {
                return Err(EntityError::NotRestorable(format!(
                    "{name} left its restore window of {window_ms} ms"
                )));
            }
        }
        self.write(t, id, &t.values(&snap), v.created, false)
    }

    /// The version precondition: lock the entity where a store can (the core
    /// checks `expected` again under the lock at commit), then compare its
    /// latest version here. `None` is no precondition.
    async fn check(
        &mut self,
        t: &EntityType,
        id: Uuid,
        expected: Option<i64>,
    ) -> Result<(), EntityError> {
        let Some(expected) = expected else {
            return Ok(());
        };
        if self.checked.contains(&(t.name.clone(), id)) {
            return Ok(());
        }
        self.lock(t, id, Some(expected));
        let actual = match self.latest(t, id).await? {
            Some(s) if !s[0].deleted => s[0].dat_tx_time,
            _ => None,
        };
        VersionConflict::check(&t.name, id, expected, actual).map_err(EntityError::Conflict)?;
        self.checked.insert((t.name.clone(), id));
        Ok(())
    }

    /// Buffer the entity's lock in every store of its parts that takes one
    /// (PostgreSQL and drevo; the others only compare), once per Unit of Work.
    fn lock(&mut self, t: &EntityType, id: Uuid, expected: Option<i64>) {
        if !self.locked.insert((t.name.clone(), id)) {
            return;
        }
        for part in &t.parts {
            match &part.spec {
                Spec::Postgres(spec) => {
                    if let Buffer::Postgres(b) = self.buffer(part) {
                        b.lock(spec, id, expected);
                    }
                }
                Spec::Drevo(spec) => {
                    if let Buffer::Drevo(b) = self.buffer(part) {
                        b.lock(spec, id, expected);
                    }
                }
                Spec::ClickHouse(_) | Spec::Iceberg(_) => {}
            }
        }
    }

    fn buffer(&mut self, part: &Part) -> &mut Buffer {
        self.buffers
            .entry(part.store.clone())
            .or_insert_with(|| match part.spec {
                Spec::Postgres(_) => Buffer::Postgres(PostgresParts::new()),
                Spec::ClickHouse(_) => Buffer::ClickHouse(ClickHouseParts::new()),
                Spec::Drevo(_) => Buffer::Drevo(DrevoParts::new()),
                Spec::Iceberg(_) => Buffer::Iceberg(IcebergParts::new()),
            })
    }

    /// This Unit of Work's own latest version of a part: `None` when it did
    /// not touch it.
    fn own(&self, part: &Part, id: Uuid) -> Option<Own> {
        let own = match self.buffers.get(&part.store)? {
            Buffer::Postgres(b) => b.latest(&part.table, id)?.map(|v| pending!(v)),
            Buffer::ClickHouse(b) => b.latest(&part.table, id)?.map(|v| pending!(v)),
            Buffer::Drevo(b) => b.latest(&part.table, id)?.map(|v| pending!(v)),
            Buffer::Iceberg(b) => b.latest(&part.table, id)?.map(|v| pending!(v)),
        };
        Some(own.map_or(Own::Erased, Own::Written))
    }

    /// The latest version of every part, this Unit of Work's writes included;
    /// `None` when a part has none.
    async fn latest(
        &mut self,
        t: &EntityType,
        id: Uuid,
    ) -> Result<Option<Vec<Version>>, EntityError> {
        let mut snap = Vec::with_capacity(t.parts.len());
        for part in &t.parts {
            let version = match self.own(part, id) {
                Some(Own::Written(v)) => Some(v),
                Some(Own::Erased) => None,
                None => self.entities.read(&mut self.lakes, part, id, None).await?,
            };
            match version {
                Some(v) => snap.push(v),
                None => return Ok(None),
            }
        }
        Ok(Some(snap))
    }

    async fn live(&mut self, t: &EntityType, id: Uuid) -> Result<Vec<Version>, EntityError> {
        match self.latest(t, id).await? {
            Some(s) if !s[0].deleted => Ok(s),
            _ => Err(EntityError::NotFound(format!("{} {id}", t.name))),
        }
    }

    fn write(
        &mut self,
        t: &EntityType,
        id: Uuid,
        parts: &[Vec<(String, RowValue)>],
        created: Option<i64>,
        deleted: bool,
    ) -> Result<(), EntityError> {
        if created.is_some() {
            // a new version of an existing entity: no write slips past a check
            self.lock(t, id, None);
        }
        for (part, values) in t.parts.iter().zip(parts) {
            let refused = |e: &dyn fmt::Display| EntityError::Invalid(format!("{}: {e}", t.name));
            match (&part.spec, self.buffer(part)) {
                (Spec::Postgres(spec), Buffer::Postgres(b)) => {
                    b.write(spec, id, values, created, deleted)
                        .map_err(|e| refused(&e))?;
                }
                (Spec::ClickHouse(spec), Buffer::ClickHouse(b)) => {
                    b.write(spec, id, values, created, deleted)
                        .map_err(|e| refused(&e))?;
                }
                (Spec::Drevo(spec), Buffer::Drevo(b)) => {
                    b.write(spec, id, values, created, deleted)
                        .map_err(|e| refused(&e))?;
                }
                (Spec::Iceberg(spec), Buffer::Iceberg(b)) => {
                    b.write(spec, id, values, created, deleted)
                        .map_err(|e| refused(&e))?;
                }
                _ => unreachable!("a store's buffer is its kind"),
            }
        }
        Ok(())
    }

    fn erase(&mut self, t: &EntityType, id: Uuid) {
        self.lock(t, id, None);
        for part in &t.parts {
            match (&part.spec, self.buffer(part)) {
                (Spec::Postgres(spec), Buffer::Postgres(b)) => b.erase(spec, id),
                (Spec::ClickHouse(spec), Buffer::ClickHouse(b)) => b.erase(spec, id),
                (Spec::Drevo(spec), Buffer::Drevo(b)) => b.erase(spec, id),
                (Spec::Iceberg(spec), Buffer::Iceberg(b)) => b.erase(spec, id),
                _ => unreachable!("a store's buffer is its kind"),
            }
        }
    }

    /// The buffered stores, ready to commit.
    fn natives(&self) -> Vec<Arc<dyn NativeStore>> {
        self.buffers
            .iter()
            .map(|(name, buffer)| -> Arc<dyn NativeStore> {
                match (&self.entities.stores[name], buffer) {
                    (PartStore::Postgres(store), Buffer::Postgres(parts)) => {
                        Arc::new(PostgresPending {
                            store: store.clone(),
                            rows: PostgresRows::new(),
                            parts: parts.clone(),
                        })
                    }
                    (PartStore::ClickHouse(store), Buffer::ClickHouse(parts)) => {
                        Arc::new(ClickHousePending {
                            store: store.clone(),
                            inserts: Vec::new(),
                            parts: parts.clone(),
                        })
                    }
                    (PartStore::Drevo(store), Buffer::Drevo(parts)) => Arc::new(DrevoPending {
                        store: store.clone(),
                        writes: rhizodat_drevo::DrevoWrites::new(),
                        parts: parts.clone(),
                    }),
                    (PartStore::Iceberg { dsn, name }, Buffer::Iceberg(parts)) => {
                        let lake = self
                            .lakes
                            .0
                            .get(name.as_ref())
                            .cloned()
                            .unwrap_or_else(|| IcebergLake::new(dsn.clone(), name.clone()));
                        Arc::new(IcebergPending {
                            lake,
                            batches: IcebergBatches::new(),
                            parts: parts.clone(),
                        })
                    }
                    _ => unreachable!("a store's buffer is its kind"),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA: &str = r#"{"v": 1, "types": [
        {"type": "crm.Customer", "valid_time": false, "soft_delete": null, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_customer", "fields": [
                {"name": "name", "type": "text"},
                {"name": "embedding", "type": "jsonb", "vector": 2}]},
            {"store": "lake", "kind": "iceberg", "table": "dat.crm_customer", "fields": [
                {"name": "joined", "type": "date"}]}]},
        {"type": "crm.Price", "valid_time": true, "soft_delete": {"window_ms": null}, "parts": [
            {"store": "pg", "kind": "postgres", "table": "crm_price", "fields": [
                {"name": "amount", "type": "numeric"},
                {"name": "valid_from", "type": "timestamptz"},
                {"name": "valid_to", "type": "timestamptz"}]}]}]}"#;

    fn schema() -> EntitySchema {
        EntitySchema::decode(SCHEMA.as_bytes()).unwrap()
    }

    fn pg(name: &str) -> PartStore {
        PartStore::Postgres(Arc::new(
            PostgresStore::new("postgresql://u@127.0.0.1:1/db", name, None).unwrap(),
        ))
    }

    fn lake(name: &str) -> PartStore {
        PartStore::Iceberg {
            dsn: "iceberg+rest://127.0.0.1:1/".into(),
            name: name.into(),
        }
    }

    fn entities(stores: Vec<PartStore>) -> Result<Entities, EntityError> {
        Entities::new(
            &schema(),
            stores,
            None,
            Arc::new(HybridLogicalClock::new()),
            Options::default(),
        )
    }

    fn message<T>(result: Result<T, EntityError>) -> String {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn the_schema_must_fit_the_stores() {
        assert!(entities(vec![pg("pg"), lake("lake")]).is_ok());
        assert!(message(entities(vec![pg("pg")])).contains("no store \"lake\""));
        assert!(
            message(entities(vec![pg("pg"), pg("lake")]))
                .contains("\"lake\" is postgres, the schema says iceberg")
        );
        assert!(message(entities(vec![pg("pg"), pg("pg"), lake("lake")])).contains("two stores"));
    }

    fn split(
        type_name: &str,
        fields: &[(&str, RowValue)],
    ) -> Result<Vec<Vec<(String, RowValue)>>, EntityError> {
        let e = entities(vec![pg("pg"), lake("lake")]).unwrap();
        let fields: Vec<_> = fields
            .iter()
            .map(|(n, v)| ((*n).to_owned(), v.clone()))
            .collect();
        e.type_of(type_name)?.split(&fields)
    }

    fn dt(text: &str) -> RowValue {
        RowValue::DateTime(text.to_owned())
    }

    #[test]
    fn fields_go_to_their_parts() {
        let parts = split(
            "crm.Customer",
            &[
                ("joined", RowValue::Date("2026-12-10".into())),
                ("name", RowValue::Str("Ada".into())),
            ],
        )
        .unwrap();
        assert_eq!(
            parts[0],
            vec![("name".to_owned(), RowValue::Str("Ada".into()))]
        );
        assert_eq!(
            parts[1],
            vec![("joined".to_owned(), RowValue::Date("2026-12-10".into()))]
        );
    }

    #[test]
    fn unknown_types_and_fields_are_refused() {
        assert!(message(split("crm.Nope", &[])).contains("unknown entity type \"crm.Nope\""));
        assert!(
            message(split("crm.Customer", &[("dat_id", RowValue::Null)]))
                .contains("unknown field \"dat_id\"")
        );
        // validity fields belong to valid-time types only
        assert!(
            message(split("crm.Customer", &[("valid_from", RowValue::Null)]))
                .contains("unknown field")
        );
    }

    #[test]
    fn vectors_have_their_dimensions() {
        let ok = RowValue::List(vec![RowValue::Float(0.5), RowValue::Int(1)]);
        assert!(split("crm.Customer", &[("embedding", ok)]).is_ok());
        assert!(split("crm.Customer", &[("embedding", RowValue::Null)]).is_ok());
        for bad in [
            RowValue::List(vec![RowValue::Float(0.5)]),
            RowValue::List(vec![RowValue::Float(f64::NAN), RowValue::Int(1)]),
            RowValue::List(vec![RowValue::Str("x".into()), RowValue::Int(1)]),
            RowValue::Str("[1, 2]".into()),
        ] {
            assert!(message(split("crm.Customer", &[("embedding", bad)])).contains("vector of 2"));
        }
    }

    #[test]
    fn a_period_is_in_every_part_and_checked() {
        let parts = split(
            "crm.Price",
            &[
                ("valid_to", dt("2027-01-01T00:00:00+00:00")),
                ("amount", RowValue::Decimal("9.50".into())),
            ],
        )
        .unwrap();
        assert_eq!(
            parts[0],
            vec![
                ("amount".to_owned(), RowValue::Decimal("9.50".into())),
                ("valid_from".to_owned(), RowValue::Null),
                ("valid_to".to_owned(), dt("2027-01-01T00:00:00+00:00")),
            ]
        );
        assert!(
            message(split(
                "crm.Price",
                &[("valid_from", dt("2027-01-01T00:00:00"))]
            ))
            .contains("time zone")
        );
        assert!(
            message(split("crm.Price", &[("valid_to", RowValue::Int(1))])).contains("is a time")
        );
        assert!(
            message(split(
                "crm.Price",
                &[
                    ("valid_from", dt("2027-01-01T01:00:00+01:00")),
                    ("valid_to", dt("2027-01-01T00:00:00Z"))
                ]
            ))
            .contains("before valid_to")
        );
    }

    #[test]
    fn the_soft_delete_window_defaults() {
        let e = Entities::new(
            &schema(),
            vec![pg("pg"), lake("lake")],
            None,
            Arc::new(HybridLogicalClock::new()),
            Options {
                default_window_ms: 5,
                attempts: 0,
            },
        )
        .unwrap();
        assert_eq!(e.type_of("crm.Price").unwrap().soft_window_ms, Some(5));
        assert_eq!(e.type_of("crm.Customer").unwrap().soft_window_ms, None);
        assert_eq!(e.attempts, 1);
        assert_eq!(e.store_names().collect::<Vec<_>>(), ["lake", "pg"]);
        assert_eq!(format!("{:?}", e.participants()).matches("lake").count(), 1);
    }

    #[test]
    fn a_snapshot_assembles_with_the_period_once() {
        let e = entities(vec![pg("pg"), lake("lake")]).unwrap();
        let t = e.type_of("crm.Price").unwrap();
        let id = Uuid::nil();
        let v = Version {
            dat_txn: Some(id),
            dat_tx_time: Some(7),
            created: Some(3),
            deleted: false,
            values: vec![
                RowValue::Decimal("1".into()),
                RowValue::Null,
                RowValue::Null,
            ],
        };
        let entity = assemble(t, id, std::slice::from_ref(&v));
        assert_eq!(entity.dat_version, Some(7));
        assert_eq!(entity.created, Some(3));
        assert_eq!(entity.fields.len(), 3);
        assert_eq!(
            t.values(&[v])[0][0],
            ("amount".to_owned(), RowValue::Decimal("1".into()))
        );
    }
}
