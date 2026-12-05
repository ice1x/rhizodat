//! A Unit of Work as a document (the port of `rhizodat.core.document`).
//!
//! Over the server (model B) a client sends a whole Unit of Work in one
//! request. The document is versioned JSON, `{"v": 1, "ops": [...]}`: a
//! non-empty list of operations, each an object named by `op` with exactly
//! its keys:
//!
//! - `add`: `type`, `dat_id`, `fields`;
//! - `update` / `save`: the same and optional `dat_version` (absent or `null`:
//!   written unchecked);
//! - `delete`: `type`, `dat_id`, optional `dat_version`; `restore`: `type`,
//!   `dat_id`;
//! - `execute`: `store`, `statement`, optional `params` (`null`, a list or an
//!   object of named values).
//!
//! `dat_id` is a hyphenated UUID, `dat_version` a 64-bit integer (the HLC
//! value). Field values and parameters are tagged like row payloads
//! ([`crate::rows`]). The format is pinned by `conformance/unit_document.json`.

use std::fmt;

use serde_json::{Map, Value as Json, json};
use uuid::Uuid;

use crate::rows::{self, RowValue};

const VERSION: i64 = 1;

/// Which entity write an [`Op::Write`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteKind {
    /// A new entity.
    Add,
    /// An existing entity, checked against `dat_version` when it is set.
    Update,
    /// `Add` or `Update`, whichever applies.
    Save,
}

impl WriteKind {
    fn name(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Update => "update",
            Self::Save => "save",
        }
    }
}

/// A statement's parameters.
#[derive(Clone, Debug, PartialEq)]
pub enum Params {
    /// No parameters.
    None,
    /// Positional parameters, in order.
    Positional(Vec<RowValue>),
    /// Named parameters.
    Named(Vec<(String, RowValue)>),
}

/// One operation of a Unit of Work.
#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    /// `add`, `update` or `save` of one entity.
    Write {
        /// Which write.
        kind: WriteKind,
        /// The entity's type name.
        type_name: String,
        /// The entity.
        dat_id: Uuid,
        /// Field values as stored (a reference is the target's `dat_id`).
        fields: Vec<(String, RowValue)>,
        /// The version the entity was read at; `None` (always for `add`):
        /// written unchecked.
        dat_version: Option<i64>,
    },
    /// A delete, checked against `dat_version` when it is set.
    Delete {
        /// The entity's type name.
        type_name: String,
        /// The entity.
        dat_id: Uuid,
        /// The expected latest version.
        dat_version: Option<i64>,
    },
    /// A restore of a soft-deleted entity.
    Restore {
        /// The entity's type name.
        type_name: String,
        /// The entity.
        dat_id: Uuid,
    },
    /// A native statement on one store's branch.
    Execute {
        /// The store.
        store: String,
        /// The statement, in the store's language.
        statement: String,
        /// Its parameters.
        params: Params,
    },
}

/// The operations of one Unit of Work, in order.
#[derive(Clone, Debug, PartialEq)]
pub struct UnitDocument {
    /// The operations.
    pub ops: Vec<Op>,
}

/// Not a Unit of Work document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentError(String);

impl fmt::Display for DocumentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid Unit of Work document: {}", self.0)
    }
}

impl std::error::Error for DocumentError {}

fn invalid(message: impl fmt::Display) -> DocumentError {
    DocumentError(message.to_string())
}

impl UnitDocument {
    /// The document as JSON.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let ops: Vec<Json> = self.ops.iter().map(encode_op).collect();
        json!({"v": VERSION, "ops": ops}).to_string().into_bytes()
    }

    /// The document in `raw`.
    ///
    /// # Errors
    ///
    /// [`DocumentError`] for anything but a well-formed version 1 document.
    pub fn decode(raw: &[u8]) -> Result<Self, DocumentError> {
        let doc: Json =
            serde_json::from_slice(raw).map_err(|e| invalid(format!("not JSON: {e}")))?;
        let doc = doc
            .as_object()
            .ok_or_else(|| invalid("a document is a JSON object"))?;
        keys(doc, "the document", &["v", "ops"], &[])?;
        let v = &doc["v"];
        if v.as_i64() != Some(VERSION) || v.is_f64() {
            return Err(invalid(format!("unsupported document version {v}")));
        }
        let ops = doc["ops"]
            .as_array()
            .filter(|ops| !ops.is_empty())
            .ok_or_else(|| invalid("ops must be a non-empty list"))?;
        let ops = ops
            .iter()
            .enumerate()
            .map(|(i, op)| decode_op(i, op))
            .collect::<Result<_, _>>()?;
        Ok(Self { ops })
    }
}

fn values(pairs: &[(String, RowValue)]) -> Json {
    Json::Object(
        pairs
            .iter()
            .map(|(k, v)| (k.clone(), rows::encode(v)))
            .collect(),
    )
}

fn encode_op(op: &Op) -> Json {
    let (mut doc, version) = match op {
        Op::Write {
            kind,
            type_name,
            dat_id,
            fields,
            dat_version,
        } => (
            json!({"op": kind.name(), "type": type_name, "dat_id": dat_id.hyphenated().to_string(),
                   "fields": values(fields)}),
            *dat_version,
        ),
        Op::Delete {
            type_name,
            dat_id,
            dat_version,
        } => (
            json!({"op": "delete", "type": type_name, "dat_id": dat_id.hyphenated().to_string()}),
            *dat_version,
        ),
        Op::Restore { type_name, dat_id } => (
            json!({"op": "restore", "type": type_name, "dat_id": dat_id.hyphenated().to_string()}),
            None,
        ),
        Op::Execute {
            store,
            statement,
            params,
        } => {
            let mut doc = json!({"op": "execute", "store": store, "statement": statement});
            match params {
                Params::None => {}
                Params::Positional(v) => {
                    doc["params"] = Json::Array(v.iter().map(rows::encode).collect());
                }
                Params::Named(v) => doc["params"] = values(v),
            }
            (doc, None)
        }
    };
    if let Some(v) = version {
        doc["dat_version"] = Json::from(v);
    }
    doc
}

fn keys(
    doc: &Map<String, Json>,
    what: &str,
    required: &[&str],
    optional: &[&str],
) -> Result<(), DocumentError> {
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

fn text(value: &Json, what: &str, empty: bool) -> Result<String, DocumentError> {
    match value.as_str() {
        Some(s) if empty || !s.is_empty() => Ok(s.to_owned()),
        _ => Err(invalid(format!("{what} must be a non-empty string"))),
    }
}

fn dat_id(value: &Json, what: &str) -> Result<Uuid, DocumentError> {
    value
        .as_str()
        .filter(|s| s.len() == 36)
        .and_then(|s| Uuid::try_parse(s).ok())
        .ok_or_else(|| invalid(format!("{what}: dat_id {value} is not a hyphenated UUID")))
}

fn version(value: Option<&Json>, what: &str) -> Result<Option<i64>, DocumentError> {
    match value {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Number(n)) if !n.is_f64() && n.as_i64().is_some() => Ok(n.as_i64()),
        Some(other) => Err(invalid(format!(
            "{what}: dat_version {other} is not a 64-bit integer"
        ))),
    }
}

fn value(v: &Json, what: &str) -> Result<RowValue, DocumentError> {
    rows::decode(v).map_err(|e| invalid(format!("{what}: {e}")))
}

fn named(v: &Json, what: &str) -> Result<Vec<(String, RowValue)>, DocumentError> {
    v.as_object()
        .ok_or_else(|| invalid(format!("{what} must be an object")))?
        .iter()
        .map(|(k, x)| Ok((k.clone(), value(x, &format!("{what} {k:?}"))?)))
        .collect()
}

fn decode_op(i: usize, op: &Json) -> Result<Op, DocumentError> {
    let what = format!("op {i}");
    let doc = op
        .as_object()
        .ok_or_else(|| invalid(format!("{what} is not an object")))?;
    let kind = doc.get("op").and_then(Json::as_str).unwrap_or_default();
    let shape: (&[&str], &[&str]) = match kind {
        "add" => (&["op", "type", "dat_id", "fields"], &[]),
        "update" | "save" => (&["op", "type", "dat_id", "fields"], &["dat_version"]),
        "delete" => (&["op", "type", "dat_id"], &["dat_version"]),
        "restore" => (&["op", "type", "dat_id"], &[]),
        "execute" => (&["op", "store", "statement"], &["params"]),
        _ => return Err(invalid(format!("{what}: unknown op {:?}", doc.get("op")))),
    };
    keys(doc, &format!("{what} ({kind})"), shape.0, shape.1)?;
    if kind == "execute" {
        let params = match doc.get("params") {
            None | Some(Json::Null) => Params::None,
            Some(Json::Array(v)) => Params::Positional(
                v.iter()
                    .enumerate()
                    .map(|(n, x)| value(x, &format!("{what}, parameter {n}")))
                    .collect::<Result<_, _>>()?,
            ),
            Some(v @ Json::Object(_)) => Params::Named(named(v, &format!("{what}, params"))?),
            Some(_) => {
                return Err(invalid(format!(
                    "{what}: params must be null, a list or an object"
                )));
            }
        };
        return Ok(Op::Execute {
            store: text(&doc["store"], &format!("{what}: store"), false)?,
            statement: text(&doc["statement"], &format!("{what}: statement"), true)?,
            params,
        });
    }
    let type_name = text(&doc["type"], &format!("{what}: type"), false)?;
    let dat_id = dat_id(&doc["dat_id"], &what)?;
    let dat_version = version(doc.get("dat_version"), &what)?;
    Ok(match kind {
        "delete" => Op::Delete {
            type_name,
            dat_id,
            dat_version,
        },
        "restore" => Op::Restore { type_name, dat_id },
        _ => Op::Write {
            kind: match kind {
                "add" => WriteKind::Add,
                "update" => WriteKind::Update,
                _ => WriteKind::Save,
            },
            type_name,
            dat_id,
            fields: named(&doc["fields"], &format!("{what}: fields"))?,
            dat_version,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(json: &str) -> Result<UnitDocument, DocumentError> {
        UnitDocument::decode(format!(r#"{{"v":1,"ops":[{json}]}}"#).as_bytes())
    }

    #[test]
    fn a_version_is_left_out_when_unchecked() {
        let id = Uuid::nil();
        let doc = UnitDocument {
            ops: vec![
                Op::Delete {
                    type_name: "t".into(),
                    dat_id: id,
                    dat_version: None,
                },
                Op::Write {
                    kind: WriteKind::Update,
                    type_name: "t".into(),
                    dat_id: id,
                    fields: vec![("n".into(), RowValue::Int(1))],
                    dat_version: Some(i64::MAX),
                },
            ],
        };
        let raw: Json = serde_json::from_slice(&doc.encode()).unwrap();
        assert!(raw["ops"][0].get("dat_version").is_none());
        assert_eq!(raw["ops"][1]["dat_version"], json!(i64::MAX));
        assert_eq!(UnitDocument::decode(&doc.encode()).unwrap(), doc);
    }

    #[test]
    fn errors_name_the_op() {
        let err = op(r#"{"op":"restore","type":"t","dat_id":"x"}"#).unwrap_err();
        assert!(err.to_string().contains("op 0"), "{err}");
        let err =
            op(r#"{"op":"execute","store":"s","statement":"x","params":[{"a":1}]}"#).unwrap_err();
        assert!(err.to_string().contains("parameter 0"), "{err}");
    }
}
