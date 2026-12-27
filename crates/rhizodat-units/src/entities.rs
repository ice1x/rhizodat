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

#[cfg(feature = "clickhouse")]
use rhizodat_clickhouse::ClickHouseStore;
#[cfg(feature = "clickhouse")]
use rhizodat_clickhouse::parts::{ChColumn, ClickHousePartSpec, ClickHouseParts};
use rhizodat_core::clock::{HlcTimestamp, HybridLogicalClock};
use rhizodat_core::coordinator::{CommitError, Outcome};
use rhizodat_core::document::{Op, UnitDocument, WriteKind};
use rhizodat_core::identity::IdGenerator;
use rhizodat_core::journal::Journal;
use rhizodat_core::rows::RowValue;
use rhizodat_core::schema::{EntitySchema, SchemaPart, SchemaType, StoreKind};
use rhizodat_core::store::{BoxError, Participant, Participants, VersionConflict};
#[cfg(feature = "drevo")]
use rhizodat_drevo::DrevoStore;
#[cfg(feature = "drevo")]
use rhizodat_drevo::parts::{DrevoPartSpec, DrevoParts, FieldKind as DrevoKind};
#[cfg(feature = "iceberg")]
use rhizodat_iceberg::IcebergBatches;
#[cfg(feature = "iceberg")]
use rhizodat_iceberg::parts::{FieldKind as IcebergKind, IcebergPartSpec, IcebergParts};
#[cfg(feature = "postgres")]
use rhizodat_postgres::parts::{ColumnType, PartSpec, PostgresParts};
#[cfg(feature = "postgres")]
use rhizodat_postgres::{PostgresRows, PostgresStore};
use uuid::Uuid;

#[cfg(feature = "clickhouse")]
use crate::ClickHousePending;
#[cfg(feature = "drevo")]
use crate::DrevoPending;
#[cfg(feature = "postgres")]
use crate::PostgresPending;
#[cfg(feature = "iceberg")]
use crate::{IcebergLake, IcebergPending};
use crate::{NativeStore, UnitError, commit};

#[cfg(not(any(
    feature = "postgres",
    feature = "clickhouse",
    feature = "drevo",
    feature = "iceberg"
)))]
compile_error!(
    "rhizodat-units needs at least one store feature: postgres, clickhouse, drevo or iceberg"
);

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
    /// The schema does not fit the stores: a part's store is missing or of
    /// another kind, two stores share a name.
    Schema(String),
    /// A store refuses a part of the schema (its table, a field or a type).
    Part {
        /// The type and store of the part.
        part: String,
        /// The store's refusal.
        source: BoxError,
    },
    /// An entity type the schema does not have.
    UnknownType(String),
    /// An operation that cannot run as given: an unknown field, a bad
    /// valid-time period or vector, an operation this runner does not take.
    Invalid(String),
    /// A value a part's store refuses (a list in a column that holds none).
    Value {
        /// The entity type.
        type_name: String,
        /// The store's refusal.
        source: BoxError,
    },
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
    /// The clock or the id generator failed (a wall clock out of range, an
    /// exhausted logical counter).
    Internal(BoxError),
    /// The commit did not happen (or its outcome is unknown: in doubt).
    Commit(UnitError),
    /// A [`BlockingEntities`] call from inside an async runtime, which it
    /// cannot block; use [`Entities`] there.
    InRuntime,
}

impl fmt::Display for EntityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Schema(m) => write!(f, "schema: {m}"),
            Self::Part { part, source } => write!(f, "schema: part {part}: {source}"),
            Self::UnknownType(t) => write!(f, "invalid: unknown entity type {t:?}"),
            Self::Invalid(m) => write!(f, "invalid: {m}"),
            Self::Value { type_name, source } => write!(f, "invalid: {type_name}: {source}"),
            Self::Exists(m) => write!(f, "entity exists: {m}"),
            Self::NotFound(m) => write!(f, "entity not found: {m}"),
            Self::NotRestorable(m) => write!(f, "not restorable: {m}"),
            Self::Conflict(c) => write!(f, "{c}"),
            Self::Store(e) => write!(f, "store: {e}"),
            Self::Internal(e) => write!(f, "internal: {e}"),
            Self::Commit(e) => write!(f, "{e}"),
            Self::InRuntime => f.write_str(
                "a blocking entities call from inside an async runtime: use Entities there",
            ),
        }
    }
}

impl std::error::Error for EntityError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Part { source, .. }
            | Self::Value { source, .. }
            | Self::Store(source)
            | Self::Internal(source) => Some(&**source),
            Self::Conflict(c) => Some(c),
            Self::Commit(e) => Some(e),
            Self::Schema(_)
            | Self::UnknownType(_)
            | Self::Invalid(_)
            | Self::Exists(_)
            | Self::NotFound(_)
            | Self::NotRestorable(_)
            | Self::InRuntime => None,
        }
    }
}

#[cfg(any(feature = "postgres", feature = "clickhouse"))]
fn store_error(e: impl Into<BoxError>) -> EntityError {
    EntityError::Store(e.into())
}

/// A store that holds entity parts, by its name.
#[derive(Clone)]
pub enum PartStore {
    /// A PostgreSQL store.
    #[cfg(feature = "postgres")]
    Postgres(Arc<PostgresStore>),
    /// A ClickHouse store.
    #[cfg(feature = "clickhouse")]
    ClickHouse(Arc<ClickHouseStore>),
    /// A drevo store.
    #[cfg(feature = "drevo")]
    Drevo(Arc<DrevoStore>),
    /// An Iceberg catalog (connected once per Unit of Work, inside its runtime).
    #[cfg(feature = "iceberg")]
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
            #[cfg(feature = "postgres")]
            Self::Postgres(s) => s.name().to_owned(),
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(s) => s.name().to_owned(),
            #[cfg(feature = "drevo")]
            Self::Drevo(s) => s.name().to_owned(),
            #[cfg(feature = "iceberg")]
            Self::Iceberg { name, .. } => name.to_string(),
        }
    }

    fn kind(&self) -> StoreKind {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => StoreKind::Postgres,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(_) => StoreKind::ClickHouse,
            #[cfg(feature = "drevo")]
            Self::Drevo(_) => StoreKind::Drevo,
            #[cfg(feature = "iceberg")]
            Self::Iceberg { .. } => StoreKind::Iceberg,
        }
    }
}

/// An Iceberg catalog, by its DSN and store name.
#[cfg(feature = "iceberg")]
#[derive(Clone)]
struct Lake {
    dsn: Arc<str>,
    name: Arc<str>,
}

/// A part's store and its spec in that store's terms: one value, so a spec
/// can never meet a store of another kind.
enum Bound {
    #[cfg(feature = "postgres")]
    Postgres(Arc<PostgresStore>, PartSpec),
    #[cfg(feature = "clickhouse")]
    ClickHouse(Arc<ClickHouseStore>, ClickHousePartSpec),
    #[cfg(feature = "drevo")]
    Drevo(Arc<DrevoStore>, DrevoPartSpec),
    #[cfg(feature = "iceberg")]
    Iceberg(Lake, IcebergPartSpec),
}

/// One store's share of one entity type.
struct Part {
    store: String,
    table: String,
    bound: Bound,
    /// The field names, in order (the validity fields last, when any).
    fields: Vec<String>,
}

/// The part's spec over `store`, which must be of the part's kind.
fn bind(type_name: &str, part: &SchemaPart, store: &PartStore) -> Result<Bound, EntityError> {
    let refused = |source: BoxError| EntityError::Part {
        part: format!("{type_name} in {:?}", part.store),
        source,
    };
    let fields = part.fields.iter();
    Ok(match store {
        #[cfg(feature = "postgres")]
        PartStore::Postgres(s) if part.kind == StoreKind::Postgres => {
            let columns = fields
                .map(|f| Ok((f.name.clone(), f.field_type.parse::<ColumnType>()?)))
                .collect::<Result<_, rhizodat_postgres::ConfigError>>()
                .map_err(|e| refused(e.into()))?;
            let spec =
                PartSpec::new(type_name, &part.table, columns).map_err(|e| refused(e.into()))?;
            Bound::Postgres(s.clone(), spec)
        }
        #[cfg(feature = "clickhouse")]
        PartStore::ClickHouse(s) if part.kind == StoreKind::ClickHouse => {
            let columns = fields
                .map(|f| Ok((f.name.clone(), f.field_type.parse::<ChColumn>()?)))
                .collect::<Result<_, rhizodat_clickhouse::ClickHouseError>>()
                .map_err(|e| refused(e.into()))?;
            let spec = ClickHousePartSpec::new(type_name, &part.table, columns)
                .map_err(|e| refused(e.into()))?;
            Bound::ClickHouse(s.clone(), spec)
        }
        #[cfg(feature = "drevo")]
        PartStore::Drevo(s) if part.kind == StoreKind::Drevo => {
            let columns = fields
                .map(|f| {
                    let kind = f.field_type.parse::<DrevoKind>()?;
                    Ok((f.name.clone(), kind, f.ref_type.is_some()))
                })
                .collect::<Result<_, rhizodat_drevo::ConfigError>>()
                .map_err(|e| refused(e.into()))?;
            let spec = DrevoPartSpec::new(type_name, &part.table, columns)
                .map_err(|e| refused(e.into()))?;
            Bound::Drevo(s.clone(), spec)
        }
        #[cfg(feature = "iceberg")]
        PartStore::Iceberg { dsn, name } if part.kind == StoreKind::Iceberg => {
            let columns = fields
                .map(|f| Ok((f.name.clone(), f.field_type.parse::<IcebergKind>()?)))
                .collect::<Result<_, rhizodat_iceberg::IcebergError>>()
                .map_err(|e| refused(e.into()))?;
            let spec = IcebergPartSpec::new(type_name, &part.table, columns)
                .map_err(|e| refused(e.into()))?;
            let lake = Lake {
                dsn: dsn.clone(),
                name: name.clone(),
            };
            Bound::Iceberg(lake, spec)
        }
        other => {
            return Err(EntityError::Schema(format!(
                "{type_name}: store {:?} is {}, the schema says {}",
                part.store,
                other.kind().name(),
                part.kind.name()
            )));
        }
    })
}

/// One entity type, as the runner uses it.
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
    fn new(
        t: &SchemaType,
        stores: &BTreeMap<String, PartStore>,
        default_window_ms: i64,
    ) -> Result<Self, EntityError> {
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
            let Some(store) = stores.get(&p.store) else {
                return Err(EntityError::Schema(format!(
                    "{}: no store {:?}",
                    t.type_name, p.store
                )));
            };
            parts.push(Part {
                store: p.store.clone(),
                table: p.table.clone(),
                bound: bind(&t.type_name, p, store)?,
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
    /// [`EntityError::Schema`] when a part's store is not among `stores` or is
    /// of another kind, or two stores share a name; [`EntityError::Part`] when
    /// a store refuses a part's spec.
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
            let kind = EntityType::new(t, &by_name, options.default_window_ms)?;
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
            .ok_or_else(|| EntityError::UnknownType(type_name.to_owned()))
    }

    /// Create every part's table (drevo: index) if missing. Idempotent.
    ///
    /// # Errors
    ///
    /// [`EntityError::Store`] with the store's error.
    pub async fn install(&self) -> Result<(), EntityError> {
        #[cfg(feature = "iceberg")]
        let mut lakes = Lakes::default();
        for t in self.types.values() {
            for part in &t.parts {
                match &part.bound {
                    #[cfg(feature = "postgres")]
                    Bound::Postgres(s, spec) => s.install_part(spec).await.map_err(store_error)?,
                    #[cfg(feature = "clickhouse")]
                    Bound::ClickHouse(s, spec) => {
                        s.install_part(spec).await.map_err(store_error)?;
                    }
                    #[cfg(feature = "drevo")]
                    Bound::Drevo(s, spec) => {
                        s.install_part(spec).await.map_err(EntityError::Store)?;
                    }
                    #[cfg(feature = "iceberg")]
                    Bound::Iceberg(lake, spec) => {
                        let store = lakes.of(lake).connect().await.map_err(EntityError::Store)?;
                        store.install_part(spec).await.map_err(EntityError::Store)?;
                    }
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
    /// [`EntityError::UnknownType`]; [`EntityError::Store`].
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
                match read(&mut lakes, part, dat_id, known_at).await? {
                    Some(v) => snap.push(v),
                    None => return Ok(None),
                }
            }
            if snap.windows(2).all(|w| w[0].dat_txn == w[1].dat_txn) {
                return Ok(Some(assemble(t, dat_id, &snap)));
            }
            known_at = snap.iter().filter_map(|v| v.dat_tx_time).min();
        }
        Ok(None)
    }

    /// Every committed version of an entity, oldest first, soft deletes
    /// included: one per meta-transaction that wrote all of its parts. Empty
    /// when it has none (or was erased).
    ///
    /// # Errors
    ///
    /// [`EntityError::UnknownType`]; [`EntityError::Store`].
    pub async fn versions(
        &self,
        type_name: &str,
        dat_id: Uuid,
    ) -> Result<Vec<Entity>, EntityError> {
        let t = self.type_of(type_name)?;
        let mut lakes = Lakes::default();
        let mut by_txn: BTreeMap<Uuid, Vec<Option<Version>>> = BTreeMap::new();
        for (i, part) in t.parts.iter().enumerate() {
            for v in history(&mut lakes, part, dat_id).await? {
                let Some(dat_txn) = v.dat_txn else { continue };
                let slots = by_txn
                    .entry(dat_txn)
                    .or_insert_with(|| t.parts.iter().map(|_| None).collect());
                if let Some(slot) = slots.get_mut(i) {
                    *slot = Some(v);
                }
            }
        }
        // a meta-transaction some store has not finished yet is not a version
        let mut complete: Vec<Vec<Version>> = by_txn
            .into_values()
            .filter_map(|slots| slots.into_iter().collect())
            .collect();
        complete.sort_by_key(|snap| snap.first().and_then(|v| v.dat_tx_time));
        Ok(complete
            .iter()
            .map(|snap| assemble(t, dat_id, snap))
            .collect())
    }

    /// The entities of a type whose latest version known at `known_at` (any,
    /// if `None`) is not a soft delete, ordered by `dat_id`; with `filter`,
    /// only those whose field equals the value.
    ///
    /// Scans every version of the part that holds the filter's field (the
    /// first part without one), then reads each match as [`get`](Self::get)
    /// does.
    ///
    /// # Errors
    ///
    /// [`EntityError::UnknownType`]; [`EntityError::Invalid`] for a filter on
    /// a field the type does not have; [`EntityError::Store`].
    pub async fn list(
        &self,
        type_name: &str,
        filter: Option<(&str, &RowValue)>,
        known_at: Option<i64>,
    ) -> Result<Vec<Entity>, EntityError> {
        let t = self.type_of(type_name)?;
        let (part, wanted) = match filter {
            Some((field, value)) => {
                let part = t
                    .owner
                    .get(field)
                    .and_then(|&i| t.parts.get(i))
                    .ok_or_else(|| {
                        EntityError::Invalid(format!("{} has no field {field:?}", t.name))
                    })?;
                let column = part.fields.iter().position(|f| f == field);
                (Some(part), column.map(|c| (field, c, value)))
            }
            None => (t.parts.first(), None),
        };
        let Some(part) = part else {
            return Ok(Vec::new());
        };
        let mut lakes = Lakes::default();
        let mut latest: BTreeMap<Uuid, Version> = BTreeMap::new();
        for (dat_id, v) in scan(&mut lakes, part, known_at).await? {
            let newer = latest
                .get(&dat_id)
                .is_none_or(|seen| seen.dat_tx_time <= v.dat_tx_time);
            if newer {
                latest.insert(dat_id, v);
            }
        }
        let mut found = Vec::new();
        for (dat_id, v) in latest {
            let matches = |values: &[RowValue]| {
                wanted.is_none_or(|(_, c, value)| values.get(c) == Some(value))
            };
            if v.deleted || !matches(&v.values) {
                continue;
            }
            // the other parts, of the same meta-transaction
            let Some(entity) = self.get(type_name, dat_id, known_at).await? else {
                continue;
            };
            let still = wanted.is_none_or(|(field, _, value)| {
                entity.fields.iter().any(|(n, v)| n == field && v == value)
            });
            if !entity.deleted && still {
                found.push(entity);
            }
        }
        Ok(found)
    }

    /// Run `doc` as one meta-transaction, again while it aborts retryably.
    ///
    /// # Errors
    ///
    /// The first operation's refusal ([`EntityError::UnknownType`], `Invalid`, `Value`,
    /// `Exists`, `NotFound`, `NotRestorable`, `Conflict`), a store's read error,
    /// or the commit's ([`EntityError::Conflict`] for a precondition that failed
    /// under the lock, [`EntityError::Commit`] otherwise).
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
                .map_err(|e| EntityError::Internal(Box::new(e)))?;
            let again = attempt < self.attempts;
            match commit(self.journal.clone(), self.clock.clone(), dat_txn, &stores).await {
                Ok(outcome) => return Ok(outcome),
                Err(UnitError::Commit(CommitError::Aborted {
                    dat_txn,
                    retryable,
                    cause,
                })) => match cause.downcast::<VersionConflict>() {
                    Ok(conflict) => return Err(EntityError::Conflict(*conflict)),
                    Err(_) if retryable && again => backoff(attempt).await,
                    Err(cause) => {
                        return Err(EntityError::Commit(UnitError::Commit(
                            CommitError::Aborted {
                                dat_txn,
                                retryable,
                                cause,
                            },
                        )));
                    }
                },
                Err(UnitError::Connect(c)) if c.retryable && again => backoff(attempt).await,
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
                    #[cfg(feature = "postgres")]
                    PartStore::Postgres(s) => s.participant(),
                    #[cfg(feature = "clickhouse")]
                    PartStore::ClickHouse(s) => s.participant(),
                    #[cfg(feature = "drevo")]
                    PartStore::Drevo(s) => s.participant(),
                    #[cfg(feature = "iceberg")]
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

    fn now(&self) -> Result<i64, EntityError> {
        self.clock
            .now()
            .map(HlcTimestamp::encode)
            .map_err(|e| EntityError::Internal(Box::new(e)))
    }
}

/// The pause before re-running a document that aborted retryably.
async fn backoff(attempt: u32) {
    tokio::time::sleep(Duration::from_millis(20 << attempt.min(6))).await;
}

/// The latest committed version of a part known at `known_at`.
#[cfg_attr(not(feature = "iceberg"), allow(unused_variables))]
async fn read(
    lakes: &mut Lakes,
    part: &Part,
    dat_id: Uuid,
    known_at: Option<i64>,
) -> Result<Option<Version>, EntityError> {
    Ok(match &part.bound {
        #[cfg(feature = "postgres")]
        Bound::Postgres(s, spec) => s
            .read_part(spec, dat_id, known_at)
            .await
            .map_err(EntityError::Store)?
            .map(|v| committed!(v)),
        #[cfg(feature = "clickhouse")]
        Bound::ClickHouse(s, spec) => s
            .read_part(spec, dat_id, known_at)
            .await
            .map_err(EntityError::Store)?
            .map(|v| committed!(v)),
        #[cfg(feature = "drevo")]
        Bound::Drevo(s, spec) => s
            .read_part(spec, dat_id, known_at)
            .await
            .map_err(EntityError::Store)?
            .map(|v| committed!(v)),
        #[cfg(feature = "iceberg")]
        Bound::Iceberg(lake, spec) => lakes
            .of(lake)
            .connect()
            .await
            .map_err(EntityError::Store)?
            .read_part(spec, dat_id, known_at)
            .await
            .map_err(EntityError::Store)?
            .map(|v| committed!(v)),
    })
}

/// Every committed version of a part, oldest first.
#[cfg_attr(not(feature = "iceberg"), allow(unused_variables))]
async fn history(
    lakes: &mut Lakes,
    part: &Part,
    dat_id: Uuid,
) -> Result<Vec<Version>, EntityError> {
    Ok(match &part.bound {
        #[cfg(feature = "postgres")]
        Bound::Postgres(s, spec) => s
            .part_history(spec, dat_id)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|v| committed!(v))
            .collect(),
        #[cfg(feature = "clickhouse")]
        Bound::ClickHouse(s, spec) => s
            .part_history(spec, dat_id)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|v| committed!(v))
            .collect(),
        #[cfg(feature = "drevo")]
        Bound::Drevo(s, spec) => s
            .part_history(spec, dat_id)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|v| committed!(v))
            .collect(),
        #[cfg(feature = "iceberg")]
        Bound::Iceberg(lake, spec) => lakes
            .of(lake)
            .connect()
            .await
            .map_err(EntityError::Store)?
            .part_history(spec, dat_id)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|v| committed!(v))
            .collect(),
    })
}

/// Every committed version of every entity's part known at `known_at` (all,
/// if `None`).
#[cfg_attr(not(feature = "iceberg"), allow(unused_variables))]
async fn scan(
    lakes: &mut Lakes,
    part: &Part,
    known_at: Option<i64>,
) -> Result<Vec<(Uuid, Version)>, EntityError> {
    Ok(match &part.bound {
        #[cfg(feature = "postgres")]
        Bound::Postgres(s, spec) => s
            .part_versions(spec, known_at)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|(id, v)| (id, committed!(v)))
            .collect(),
        #[cfg(feature = "clickhouse")]
        Bound::ClickHouse(s, spec) => s
            .part_versions(spec, known_at)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|(id, v)| (id, committed!(v)))
            .collect(),
        #[cfg(feature = "drevo")]
        Bound::Drevo(s, spec) => s
            .part_versions(spec, known_at)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|(id, v)| (id, committed!(v)))
            .collect(),
        #[cfg(feature = "iceberg")]
        Bound::Iceberg(lake, spec) => lakes
            .of(lake)
            .connect()
            .await
            .map_err(EntityError::Store)?
            .part_versions(spec, known_at)
            .await
            .map_err(EntityError::Store)?
            .into_iter()
            .map(|(id, v)| (id, committed!(v)))
            .collect(),
    })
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
    // every type has a part (the schema refuses one without), so a complete
    // snapshot has a first version
    let (dat_version, created, deleted) = snap.first().map_or((None, None, false), |v| {
        (v.dat_tx_time, v.created, v.deleted)
    });
    Entity {
        dat_id,
        dat_version,
        created,
        deleted,
        fields,
    }
}

/// The Iceberg catalogs of one Unit of Work (or one read), connected on first use.
#[derive(Default)]
struct Lakes(#[cfg(feature = "iceberg")] BTreeMap<String, IcebergLake>);

#[cfg(feature = "iceberg")]
impl Lakes {
    fn of(&mut self, lake: &Lake) -> &IcebergLake {
        self.0
            .entry(lake.name.to_string())
            .or_insert_with(|| IcebergLake::new(lake.dsn.clone(), lake.name.clone()))
    }
}

/// A part this Unit of Work touched.
enum Own {
    /// It wrote this version last.
    Written(Version),
    /// It erased the part last.
    Erased,
}

/// The buffered parts of one Unit of Work, by store kind and name, each with
/// its store: a buffer can only ever hold its own kind's parts.
#[derive(Default)]
struct Buffers {
    #[cfg(feature = "postgres")]
    postgres: BTreeMap<String, (Arc<PostgresStore>, PostgresParts)>,
    #[cfg(feature = "clickhouse")]
    clickhouse: BTreeMap<String, (Arc<ClickHouseStore>, ClickHouseParts)>,
    #[cfg(feature = "drevo")]
    drevo: BTreeMap<String, (Arc<DrevoStore>, DrevoParts)>,
    #[cfg(feature = "iceberg")]
    iceberg: BTreeMap<String, (Lake, IcebergParts)>,
}

/// The buffer of `name` in `map`, made on first use.
fn slot<'m, S: Clone, P: Default>(
    map: &'m mut BTreeMap<String, (S, P)>,
    name: &str,
    store: &S,
) -> &'m mut P {
    &mut map
        .entry(name.to_owned())
        .or_insert_with(|| (store.clone(), P::default()))
        .1
}

/// One run of a document: its buffered parts and what it checked and locked.
struct Unit<'a> {
    entities: &'a Entities,
    buffers: Buffers,
    lakes: Lakes,
    checked: BTreeSet<(String, Uuid)>,
    locked: BTreeSet<(String, Uuid)>,
}

impl<'a> Unit<'a> {
    fn new(entities: &'a Entities) -> Self {
        Self {
            entities,
            buffers: Buffers::default(),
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
    #[cfg_attr(
        not(any(feature = "postgres", feature = "drevo")),
        allow(unused_variables)
    )]
    fn lock(&mut self, t: &EntityType, id: Uuid, expected: Option<i64>) {
        if !self.locked.insert((t.name.clone(), id)) {
            return;
        }
        for part in &t.parts {
            match &part.bound {
                #[cfg(feature = "postgres")]
                Bound::Postgres(s, spec) => {
                    slot(&mut self.buffers.postgres, &part.store, s).lock(spec, id, expected);
                }
                #[cfg(feature = "drevo")]
                Bound::Drevo(s, spec) => {
                    slot(&mut self.buffers.drevo, &part.store, s).lock(spec, id, expected);
                }
                #[cfg(feature = "clickhouse")]
                Bound::ClickHouse(..) => {}
                #[cfg(feature = "iceberg")]
                Bound::Iceberg(..) => {}
            }
        }
    }

    /// This Unit of Work's own latest version of a part: `None` when it did
    /// not touch it.
    fn own(&self, part: &Part, id: Uuid) -> Option<Own> {
        let (store, table) = (&part.store, &part.table);
        let own = match &part.bound {
            #[cfg(feature = "postgres")]
            Bound::Postgres(..) => self
                .buffers
                .postgres
                .get(store)?
                .1
                .latest(table, id)?
                .map(|v| pending!(v)),
            #[cfg(feature = "clickhouse")]
            Bound::ClickHouse(..) => self
                .buffers
                .clickhouse
                .get(store)?
                .1
                .latest(table, id)?
                .map(|v| pending!(v)),
            #[cfg(feature = "drevo")]
            Bound::Drevo(..) => self
                .buffers
                .drevo
                .get(store)?
                .1
                .latest(table, id)?
                .map(|v| pending!(v)),
            #[cfg(feature = "iceberg")]
            Bound::Iceberg(..) => self
                .buffers
                .iceberg
                .get(store)?
                .1
                .latest(table, id)?
                .map(|v| pending!(v)),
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
                None => read(&mut self.lakes, part, id, None).await?,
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
            Some(s) if s.first().is_some_and(|v| !v.deleted) => Ok(s),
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
        let refused = |source: BoxError| EntityError::Value {
            type_name: t.name.clone(),
            source,
        };
        for (part, values) in t.parts.iter().zip(parts) {
            let b = &mut self.buffers;
            match &part.bound {
                #[cfg(feature = "postgres")]
                Bound::Postgres(s, spec) => slot(&mut b.postgres, &part.store, s)
                    .write(spec, id, values, created, deleted)
                    .map_err(|e| refused(e.into()))?,
                #[cfg(feature = "clickhouse")]
                Bound::ClickHouse(s, spec) => slot(&mut b.clickhouse, &part.store, s)
                    .write(spec, id, values, created, deleted)
                    .map_err(|e| refused(e.into()))?,
                #[cfg(feature = "drevo")]
                Bound::Drevo(s, spec) => slot(&mut b.drevo, &part.store, s)
                    .write(spec, id, values, created, deleted)
                    .map_err(|e| refused(e.into()))?,
                #[cfg(feature = "iceberg")]
                Bound::Iceberg(lake, spec) => slot(&mut b.iceberg, &part.store, lake)
                    .write(spec, id, values, created, deleted)
                    .map_err(|e| refused(e.into()))?,
            }
        }
        Ok(())
    }

    fn erase(&mut self, t: &EntityType, id: Uuid) {
        self.lock(t, id, None);
        for part in &t.parts {
            let b = &mut self.buffers;
            match &part.bound {
                #[cfg(feature = "postgres")]
                Bound::Postgres(s, spec) => slot(&mut b.postgres, &part.store, s).erase(spec, id),
                #[cfg(feature = "clickhouse")]
                Bound::ClickHouse(s, spec) => {
                    slot(&mut b.clickhouse, &part.store, s).erase(spec, id);
                }
                #[cfg(feature = "drevo")]
                Bound::Drevo(s, spec) => slot(&mut b.drevo, &part.store, s).erase(spec, id),
                #[cfg(feature = "iceberg")]
                Bound::Iceberg(lake, spec) => {
                    slot(&mut b.iceberg, &part.store, lake).erase(spec, id);
                }
            }
        }
    }

    /// The buffered stores, ready to commit.
    fn natives(&mut self) -> Vec<Arc<dyn NativeStore>> {
        let mut out: Vec<Arc<dyn NativeStore>> = Vec::new();
        #[cfg(feature = "postgres")]
        for (store, parts) in self.buffers.postgres.values() {
            out.push(Arc::new(PostgresPending {
                store: store.clone(),
                rows: PostgresRows::new(),
                parts: parts.clone(),
            }));
        }
        #[cfg(feature = "clickhouse")]
        for (store, parts) in self.buffers.clickhouse.values() {
            out.push(Arc::new(ClickHousePending {
                store: store.clone(),
                inserts: Vec::new(),
                parts: parts.clone(),
            }));
        }
        #[cfg(feature = "drevo")]
        for (store, parts) in self.buffers.drevo.values() {
            out.push(Arc::new(DrevoPending {
                store: store.clone(),
                writes: rhizodat_drevo::DrevoWrites::new(),
                parts: parts.clone(),
            }));
        }
        #[cfg(feature = "iceberg")]
        for (lake, parts) in self.buffers.iceberg.values() {
            // the lake the reads connected, so the commit reuses its catalog
            out.push(Arc::new(IcebergPending {
                lake: self.lakes.of(lake).clone(),
                batches: IcebergBatches::new(),
                parts: parts.clone(),
            }));
        }
        out
    }
}

/// [`Entities`] for a caller without an async runtime (a CLI, a sync
/// library): each call blocks on the wrapper's own current-thread runtime,
/// which also drives the stores' connection tasks.
pub struct BlockingEntities {
    entities: Entities,
    /// `None` only while dropping.
    runtime: Option<tokio::runtime::Runtime>,
}

impl BlockingEntities {
    /// Wrap `entities` with a runtime of its own.
    ///
    /// # Errors
    ///
    /// When the runtime cannot be built (the operating system refuses its
    /// I/O driver).
    pub fn new(entities: Entities) -> std::io::Result<Self> {
        Ok(Self {
            entities,
            runtime: Some(crate::runtime()?),
        })
    }

    fn block<T>(
        &self,
        call: impl std::future::Future<Output = Result<T, EntityError>>,
    ) -> Result<T, EntityError> {
        // blocking inside a runtime would panic (and stall its other tasks)
        let outside = tokio::runtime::Handle::try_current().is_err();
        match &self.runtime {
            Some(runtime) if outside => runtime.block_on(call),
            _ => Err(EntityError::InRuntime),
        }
    }

    /// [`Entities::install`].
    ///
    /// # Errors
    ///
    /// As [`Entities::install`]; [`EntityError::InRuntime`].
    pub fn install(&self) -> Result<(), EntityError> {
        self.block(self.entities.install())
    }

    /// [`Entities::run`].
    ///
    /// # Errors
    ///
    /// As [`Entities::run`]; [`EntityError::InRuntime`].
    pub fn run(&self, doc: &UnitDocument) -> Result<Outcome, EntityError> {
        self.block(self.entities.run(doc))
    }

    /// [`Entities::get`].
    ///
    /// # Errors
    ///
    /// As [`Entities::get`]; [`EntityError::InRuntime`].
    pub fn get(
        &self,
        type_name: &str,
        dat_id: Uuid,
        known_at: Option<i64>,
    ) -> Result<Option<Entity>, EntityError> {
        self.block(self.entities.get(type_name, dat_id, known_at))
    }

    /// [`Entities::versions`].
    ///
    /// # Errors
    ///
    /// As [`Entities::versions`]; [`EntityError::InRuntime`].
    pub fn versions(&self, type_name: &str, dat_id: Uuid) -> Result<Vec<Entity>, EntityError> {
        self.block(self.entities.versions(type_name, dat_id))
    }

    /// [`Entities::list`].
    ///
    /// # Errors
    ///
    /// As [`Entities::list`]; [`EntityError::InRuntime`].
    pub fn list(
        &self,
        type_name: &str,
        filter: Option<(&str, &RowValue)>,
        known_at: Option<i64>,
    ) -> Result<Vec<Entity>, EntityError> {
        self.block(self.entities.list(type_name, filter, known_at))
    }
}

impl Drop for BlockingEntities {
    /// Shut the runtime down without waiting: dropping a runtime the usual
    /// way panics inside an async context, and a finished call leaves
    /// nothing to wait for.
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(all(
    test,
    feature = "postgres",
    feature = "clickhouse",
    feature = "drevo",
    feature = "iceberg"
))]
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
        let participants = e.participants();
        assert_eq!(
            participants.iter().map(|(n, _)| n).collect::<Vec<_>>(),
            ["lake", "pg"]
        );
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

    #[test]
    fn a_refused_part_keeps_the_store_error() {
        use std::error::Error as _;
        let part = SchemaPart {
            store: "pg".into(),
            kind: StoreKind::Postgres,
            table: "crm_customer".into(),
            fields: vec![rhizodat_core::schema::SchemaField {
                name: "name".into(),
                field_type: "varchar".into(),
                ref_type: None,
                vector: None,
            }],
        };
        let error = bind("crm.Customer", &part, &pg("pg")).err().unwrap();
        assert!(matches!(&error, EntityError::Part { .. }), "{error}");
        let source = error.source().unwrap();
        assert!(
            source
                .downcast_ref::<rhizodat_postgres::ConfigError>()
                .is_some()
        );
        assert!(error.to_string().contains("varchar"), "{error}");
    }

    #[test]
    fn a_value_the_store_refuses_keeps_its_error() {
        use std::error::Error as _;
        let e = entities(vec![pg("pg"), lake("lake")]).unwrap();
        let t = e.type_of("crm.Customer").unwrap();
        let mut unit = Unit::new(&e);
        let list = vec![("name".to_owned(), RowValue::List(vec![RowValue::Int(1)]))];
        let error = unit
            .write(t, Uuid::nil(), &[list, Vec::new()], None, false)
            .unwrap_err();
        assert!(
            matches!(&error, EntityError::Value { type_name, .. } if type_name == "crm.Customer")
        );
        assert!(error.source().is_some());
        // nothing half-written for the part that refused
        assert!(unit.own(&t.parts[0], Uuid::nil()).is_none());
    }

    #[test]
    fn commit_errors_chain_their_cause() {
        use std::error::Error as _;
        let error = EntityError::Commit(UnitError::Commit(CommitError::Aborted {
            dat_txn: Uuid::nil(),
            retryable: false,
            cause: Box::new(VersionConflict {
                type_name: "t".into(),
                dat_id: Uuid::nil(),
                expected: 1,
                actual: None,
            }),
        }));
        let unit = error.source().unwrap();
        let commit = unit.source().unwrap();
        assert!(
            commit
                .source()
                .unwrap()
                .downcast_ref::<VersionConflict>()
                .is_some()
        );
        let internal =
            EntityError::Internal(Box::new(rhizodat_core::clock::ClockError::OutOfRange(-1)));
        assert!(
            internal
                .source()
                .unwrap()
                .downcast_ref::<rhizodat_core::clock::ClockError>()
                .is_some()
        );
    }
}
