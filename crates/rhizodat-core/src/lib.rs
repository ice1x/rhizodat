//! The rhizodat protocol core.
//!
//! One implementation of the parts that must behave identically in every
//! language binding: identity (UUIDv7), the hybrid logical clock, branch gids,
//! the journal state machine, connection strings, the commit protocol,
//! recovery and the migration file format. The Python package in this
//! repository is the executable specification; both implementations pass the
//! vectors in `conformance/` bit for bit.

pub mod adapter;
pub mod clock;
pub mod coordinator;
pub mod document;
pub mod dsn;
pub mod gid;
pub mod identity;
pub mod journal;
pub mod migrations;
pub mod recovery;
pub mod retry;
pub mod rows;
pub mod schema;
pub mod staged;
pub mod store;
pub mod timer;
