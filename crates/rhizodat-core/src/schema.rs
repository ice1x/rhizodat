//! The entity schema file (the port of `rhizodat.core.schema`).
//!
//! What a process without the application's classes (the server) knows of the
//! entity types: each type's parts per store, how each store types their
//! fields, references, vectors, valid time and soft delete. The Python
//! reference generates the file from `@entity` types with the store adapters'
//! own rules. Field types are a closed set per store kind, since a server puts
//! them into DDL. The format is pinned by `conformance/entity_schema.json`.

use std::collections::BTreeSet;
use std::fmt;

use serde_json::{Map, Value as Json, json};

const VERSION: i64 = 1;
const VALIDITY: [&str; 2] = ["valid_from", "valid_to"];

/// The kind of store a part lives in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreKind {
    /// PostgreSQL.
    Postgres,
    /// ClickHouse.
    ClickHouse,
    /// drevo.
    Drevo,
    /// Apache Iceberg.
    Iceberg,
}

impl StoreKind {
    /// The kind's name in the file.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::ClickHouse => "clickhouse",
            Self::Drevo => "drevo",
            Self::Iceberg => "iceberg",
        }
    }

    /// The field types a part of this kind may have.
    #[must_use]
    pub fn field_types(self) -> &'static [&'static str] {
        match self {
            Self::Postgres => &[
                "text",
                "boolean",
                "bigint",
                "double precision",
                "numeric",
                "timestamptz",
                "date",
                "uuid",
                "bytea",
                "jsonb",
            ],
            Self::ClickHouse => &[
                "String",
                "Bool",
                "Int64",
                "Float64",
                "DateTime64(6, 'UTC')",
                "Date32",
                "UUID",
                "json",
            ],
            Self::Drevo => &["native", "uuid", "json"],
            Self::Iceberg => &[
                "string",
                "boolean",
                "long",
                "double",
                "binary",
                "timestamptz",
                "date",
                "id",
                "json",
            ],
        }
    }

    /// Every kind.
    pub const ALL: [Self; 4] = [Self::Postgres, Self::ClickHouse, Self::Drevo, Self::Iceberg];

    fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.name() == name)
    }
}

/// One field of a part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaField {
    /// The field.
    pub name: String,
    /// The store's type for it (one of [`StoreKind::field_types`]).
    pub field_type: String,
    /// A reference's target type name.
    pub ref_type: Option<String>,
    /// A vector field's dimensions.
    pub vector: Option<i64>,
}

/// One store's share of one entity type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaPart {
    /// The store's name.
    pub store: String,
    /// The store's kind.
    pub kind: StoreKind,
    /// The table (drevo: label; Iceberg: `namespace.table`).
    pub table: String,
    /// The fields, in order.
    pub fields: Vec<SchemaField>,
}

/// One entity type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaType {
    /// The type name (`crm.Order`).
    pub type_name: String,
    /// Whether versions carry `valid_from` / `valid_to`.
    pub valid_time: bool,
    /// Whether a delete hides the entity for a window instead of erasing it.
    pub soft_delete: bool,
    /// The type's own window; `None`: the default.
    pub soft_delete_window_ms: Option<i64>,
    /// Its parts, one per store.
    pub parts: Vec<SchemaPart>,
}

/// Every entity type a process knows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntitySchema {
    /// The types.
    pub types: Vec<SchemaType>,
}

/// Not an entity schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaError(String);

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid entity schema: {}", self.0)
    }
}

impl std::error::Error for SchemaError {}

fn invalid(message: impl fmt::Display) -> SchemaError {
    SchemaError(message.to_string())
}

impl EntitySchema {
    /// The type named `type_name`.
    #[must_use]
    pub fn get(&self, type_name: &str) -> Option<&SchemaType> {
        self.types.iter().find(|t| t.type_name == type_name)
    }

    /// The schema as JSON.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let types: Vec<Json> = self.types.iter().map(encode_type).collect();
        json!({"v": VERSION, "types": types})
            .to_string()
            .into_bytes()
    }

    /// The schema in `raw`.
    ///
    /// # Errors
    ///
    /// [`SchemaError`] for anything but a well-formed version 1 schema.
    pub fn decode(raw: &[u8]) -> Result<Self, SchemaError> {
        let doc: Json =
            serde_json::from_slice(raw).map_err(|e| invalid(format!("not JSON: {e}")))?;
        let doc = object(&doc, "the schema")?;
        keys(doc, "the schema", &["v", "types"], &[])?;
        let v = &doc["v"];
        if v.as_i64() != Some(VERSION) || v.is_f64() {
            return Err(invalid(format!("unsupported schema version {v}")));
        }
        let types = list(&doc["types"], "types")?
            .iter()
            .enumerate()
            .map(|(i, t)| decode_type(i, t))
            .collect::<Result<_, _>>()?;
        let schema = Self { types };
        schema.check()?;
        Ok(schema)
    }

    /// What one type, part or field cannot check alone.
    fn check(&self) -> Result<(), SchemaError> {
        let mut names = BTreeSet::new();
        for t in &self.types {
            let name = &t.type_name;
            if !names.insert(name.as_str()) {
                return Err(invalid(format!("two types are named {name:?}")));
            }
            let mut stores = BTreeSet::new();
            let mut owned = BTreeSet::new();
            for p in &t.parts {
                let at = format!("{name}, store {:?}", p.store);
                if !stores.insert(p.store.as_str()) {
                    return Err(invalid(format!("{name}: two parts in store {:?}", p.store)));
                }
                let pieces: Vec<&str> = p.table.split('.').collect();
                let want = if p.kind == StoreKind::Iceberg { 2 } else { 1 };
                if pieces.len() != want || !pieces.iter().all(|x| is_table(x)) {
                    return Err(invalid(format!("{at}: invalid table {:?}", p.table)));
                }
                if t.valid_time {
                    let tail: Vec<&str> = p
                        .fields
                        .iter()
                        .rev()
                        .take(2)
                        .rev()
                        .map(|f| f.name.as_str())
                        .collect();
                    if tail != VALIDITY {
                        return Err(invalid(format!(
                            "{at}: a valid-time part ends with valid_from, valid_to"
                        )));
                    }
                }
                for f in &p.fields {
                    if !p.kind.field_types().contains(&f.field_type.as_str()) {
                        return Err(invalid(format!(
                            "{at}: {:?} has type {:?}, not a {} one",
                            f.name,
                            f.field_type,
                            p.kind.name()
                        )));
                    }
                    let period = VALIDITY.contains(&f.name.as_str());
                    if t.valid_time && period {
                        continue;
                    }
                    if period || f.name.starts_with("dat_") {
                        return Err(invalid(format!("{at}: {:?} is a reserved name", f.name)));
                    }
                    if !owned.insert(f.name.as_str()) {
                        return Err(invalid(format!(
                            "{name}: field {:?} is in two parts",
                            f.name
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

fn is_table(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
}

fn encode_type(t: &SchemaType) -> Json {
    let parts: Vec<Json> = t
        .parts
        .iter()
        .map(|p| {
            let fields: Vec<Json> = p
                .fields
                .iter()
                .map(|f| {
                    let mut doc = json!({"name": f.name, "type": f.field_type});
                    if let Some(r) = &f.ref_type {
                        doc["ref"] = json!(r);
                    }
                    if let Some(n) = f.vector {
                        doc["vector"] = json!(n);
                    }
                    doc
                })
                .collect();
            json!({"store": p.store, "kind": p.kind.name(), "table": p.table, "fields": fields})
        })
        .collect();
    let soft = if t.soft_delete {
        json!({"window_ms": t.soft_delete_window_ms})
    } else {
        Json::Null
    };
    json!({"type": t.type_name, "valid_time": t.valid_time, "soft_delete": soft, "parts": parts})
}

fn object<'a>(value: &'a Json, what: &str) -> Result<&'a Map<String, Json>, SchemaError> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{what} is not an object")))
}

fn list<'a>(value: &'a Json, what: &str) -> Result<&'a Vec<Json>, SchemaError> {
    value
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{what} must be a non-empty list")))
}

fn keys(
    doc: &Map<String, Json>,
    what: &str,
    required: &[&str],
    optional: &[&str],
) -> Result<(), SchemaError> {
    if let Some(missing) = required.iter().find(|k| !doc.contains_key(**k)) {
        return Err(invalid(format!("{what} lacks {missing:?}")));
    }
    if let Some(unknown) = doc
        .keys()
        .find(|k| !required.contains(&k.as_str()) && !optional.contains(&k.as_str()))
    {
        return Err(invalid(format!("{what} has an unknown key {unknown:?}")));
    }
    Ok(())
}

fn text(value: &Json, what: &str) -> Result<String, SchemaError> {
    match value.as_str() {
        Some(s) if !s.is_empty() && !s.contains('\0') => Ok(s.to_owned()),
        _ => Err(invalid(format!("{what} must be a non-empty string"))),
    }
}

fn count(value: &Json, what: &str) -> Result<i64, SchemaError> {
    match value {
        Json::Number(n) if !n.is_f64() => n.as_i64().filter(|v| *v >= 1),
        _ => None,
    }
    .ok_or_else(|| invalid(format!("{what} must be a positive 64-bit integer")))
}

fn decode_field(value: &Json, what: &str) -> Result<SchemaField, SchemaError> {
    let doc = object(value, what)?;
    keys(doc, what, &["name", "type"], &["ref", "vector"])?;
    Ok(SchemaField {
        name: text(&doc["name"], &format!("{what}: name"))?,
        field_type: text(&doc["type"], &format!("{what}: type"))?,
        ref_type: doc
            .get("ref")
            .map(|r| text(r, &format!("{what}: ref")))
            .transpose()?,
        vector: doc
            .get("vector")
            .map(|n| count(n, &format!("{what}: vector")))
            .transpose()?,
    })
}

fn decode_part(value: &Json, what: &str) -> Result<SchemaPart, SchemaError> {
    let doc = object(value, what)?;
    keys(doc, what, &["store", "kind", "table", "fields"], &[])?;
    let kind = text(&doc["kind"], &format!("{what}: kind"))?;
    Ok(SchemaPart {
        store: text(&doc["store"], &format!("{what}: store"))?,
        kind: StoreKind::parse(&kind)
            .ok_or_else(|| invalid(format!("{what}: unknown kind {kind:?}")))?,
        table: text(&doc["table"], &format!("{what}: table"))?,
        fields: list(&doc["fields"], &format!("{what}: fields"))?
            .iter()
            .enumerate()
            .map(|(i, f)| decode_field(f, &format!("{what}, field {i}")))
            .collect::<Result<_, _>>()?,
    })
}

fn decode_type(i: usize, value: &Json) -> Result<SchemaType, SchemaError> {
    let what = format!("type {i}");
    let doc = object(value, &what)?;
    keys(
        doc,
        &what,
        &["type", "valid_time", "soft_delete", "parts"],
        &[],
    )?;
    let valid_time = doc["valid_time"]
        .as_bool()
        .ok_or_else(|| invalid(format!("{what}: valid_time must be true or false")))?;
    let (soft_delete, soft_delete_window_ms) = match &doc["soft_delete"] {
        Json::Null => (false, None),
        soft => {
            let at = format!("{what}: soft_delete");
            let soft = object(soft, &at)?;
            keys(soft, &at, &["window_ms"], &[])?;
            match &soft["window_ms"] {
                Json::Null => (true, None),
                n => (true, Some(count(n, &format!("{at}.window_ms"))?)),
            }
        }
    };
    Ok(SchemaType {
        type_name: text(&doc["type"], &format!("{what}: type"))?,
        valid_time,
        soft_delete,
        soft_delete_window_ms,
        parts: list(&doc["parts"], &format!("{what}: parts"))?
            .iter()
            .enumerate()
            .map(|(j, p)| decode_part(p, &format!("{what}, part {j}")))
            .collect::<Result<_, _>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_type_is_found_by_name() {
        let raw = br#"{"v":1,"types":[{"type":"t","valid_time":false,"soft_delete":null,
            "parts":[{"store":"pg","kind":"postgres","table":"t","fields":[{"name":"x","type":"text"}]}]}]}"#;
        let schema = EntitySchema::decode(raw).unwrap();
        assert_eq!(schema.get("t").unwrap().parts[0].kind, StoreKind::Postgres);
        assert!(schema.get("u").is_none());
        assert_eq!(EntitySchema::decode(&schema.encode()).unwrap(), schema);
    }
}
