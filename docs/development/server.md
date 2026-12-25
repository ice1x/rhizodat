# Server mode: the transaction model

Status: **decided 2026-11-26** (model B, preconditions on by default,
HTTP/JSON); being built in the order of the first slice below. It settles the
open question in the [plan](../plan.md#server-mode-after-v01): how a client's
transaction runs over the network.

## What a transaction is today

In both facades, an application writes a transaction as a function of a Unit of
Work, and `dat.transaction(func)` runs it:

1. **Work.** `func(uow)` reads and writes through the branches. PostgreSQL and
   drevo hold an open transaction from the branch's first use: a PostgreSQL
   connection, with the row locks its writes take, and a drevo snapshot.
   ClickHouse rows are buffered in memory; Iceberg data files are written.
2. **Commit.** Stage, prepare, decide, finish (see
   [meta-transactions](../concepts/transactions.md)). The journal's `ACTIVE`
   record is written only at stage, and drevo's prepared fence is raised only
   at prepare, so both belong to the commit, not to the work.
3. **Retry.** A retryable failure (a serialization failure, a drevo conflict or
   prepared fence, a journal conflict) rolls everything back and **calls
   `func` again** with a new Unit of Work, with backoff, until `Retry` gives up.

Point 3 is what the network changes: a server cannot call the client's function
again.

## The two models

### A. Sessions: `begin` / `execute` / `commit`

The server keeps a Unit of Work per session between requests.

- **Holds while the client is idle:** a PostgreSQL connection and its row locks,
  an open drevo transaction, buffered ClickHouse rows and written Iceberg data
  files on the server. It does **not** hold the journal record or drevo's
  prepared fence (the plan said it did; both come at commit, which the server
  runs in one go).
- **Retry:** the client library reruns its function on a retryable error, as
  `dat.transaction` does now. Application logic may sit between statements,
  including reads of the transaction's own writes.
- **Failure modes:** a slow or dead client keeps the locks and the connection
  until a session timeout; the server needs that timeout, a cap on open
  sessions, and cleanup of Iceberg files written by sessions that are never
  committed. A session is pinned to one server instance, so a crashed instance
  loses its open sessions (their work is uncommitted; nothing is in doubt).

### B. One request per Unit of Work

The client sends the whole Unit of Work in one request: entity writes (add,
update, delete per repository) and native statements per store, plus
**preconditions**. The server runs work and commit with no client round trip
and answers with the outcome.

- **Holds while the client is idle:** nothing. Locks live for one request.
- **Retry:** the server retries what it can by itself (a serialization failure
  or a drevo conflict on the request's own statements: rerun the same request).
  When a precondition fails, it answers with the conflict and the client
  library rereads and resends: the read-modify-write loop of `dat.transaction`,
  with the read outside the transaction.
- **Preconditions** make that correct. A write carries the version it was based
  on (the entity's `dat_tx_time` as read), and the server checks it inside the
  transaction before writing; a mismatch is a retryable conflict. Without them,
  two clients updating the same entity from stale reads lose one update. The
  repositories have no such check today (the open transaction is what protects
  a read-modify-write), so this is new work in the core, useful in-process too.
- **Limits:** no logic between statements, no reading the transaction's own
  writes, and a request must fit in memory (large imports stay in-process or
  get their own streaming endpoint).

## Recommendation

**B first, A later only if users need it.**

- B keeps every lock inside one request, so a server instance is stateless
  between requests: any instance can serve any request, the journal's
  compare-and-set already makes concurrent coordinators safe, and a crashed
  instance leaves only what recovery already handles.
- The two retry levels match what goes wrong: contention on a statement is
  retried by the server, a stale read by the client, and both stay bounded by
  `Retry`.
- The rhizodat use cases are mostly entity writes (the scenarios in
  `tests/scenarios/`), which B covers with preconditions; the ones that need
  logic inside the transaction can keep the library in-process, which stays the
  core.
- A can be added on the same core later as an opt-in, with a short session
  timeout (seconds) and per-instance limits.

## First slice

1. Preconditions in the core and both facades (below): `dat_version` on
   entities, `VersionConflict`, the per-store lock (TDD, in-process first;
   Python reference, then Rust and Go).
2. A Unit of Work as data: a serialisable list of operations, in the C ABI's
   tagged-JSON value format (already the journal's row format), so a request is
   one document. Conformance vectors for it. **Done:** `rhizodat.core.document`
   (Python reference, with `apply`) and `rhizodat_core::document` (Rust),
   pinned by `conformance/unit_document.json`; the format is described below.
3. `rhizodat-server` in Rust: one endpoint that runs such a document through the
   coordinator over HTTP/JSON, recovery as a background task, health and
   metrics. The server knows the entity types from an **entity schema file**
   (decided 2026-12-05, below), not from the application's classes.
   **Done:** the schema file, `rhizodat_units::entities` (the repository
   logic over it) and the `rhizodat-server` crate (below).
4. A client in Python and Go that builds the document from repositories and
   retries on conflict.

## Preconditions: how a check stays atomic

An entity read carries its **version**, `dat_version`: the `dat_tx_time` (the
HLC value) of the version it was assembled from. `update` of an entity whose
`dat_version` is set checks that the latest committed version is still that
one, else raises `VersionConflict`; `delete(dat_id, expected_version=...)`
does the same for a given version. An entity built by hand (`dat_version` is
`None`) and a `delete` without a version are written unchecked, as today; over
the server, the client library sends the version of what it read. A write stamps the
returned entity with the new `dat_version`, so updating the same object again
works.

Reading the latest version and comparing is not enough: a new version is a new
row (a new node), so two writers that both read version 1 would both pass the
check and both write. Each transactional store therefore serialises the
writers of one entity first, then reads:

- **PostgreSQL:** `pg_advisory_xact_lock` on the part table and the `dat_id`,
  then the read. A second writer waits on the lock until the first one's
  `COMMIT PREPARED` (a transaction-level advisory lock is kept across
  `PREPARE TRANSACTION`: checked on PostgreSQL 16), then its read, a new
  statement under `READ COMMITTED`, sees the new version and fails the check.
- **drevo:** the write sets a property on the entity's anchor node
  `(:DatEntity {dat_id})`. Two writers of one entity then write one record, and
  drevo refuses the second at commit (`Transaction.Outdated`, retryable;
  checked on 0.0.90); the retry reads again and fails the check.
- **ClickHouse and Iceberg** have no such lock: the check reads and compares,
  which catches a stale read but not two writers racing. An entity with a part
  in PostgreSQL or drevo is protected by that part, since every part of a
  version commits in one meta-transaction.

`VersionConflict` is not retried inside `dat.transaction`, whose function
would write the same stale entity again: the caller reads again. Over the
server it is a `409` with the current version, and the client library rereads
and resends.

## Decisions (2026-11-26)

1. The model: **B**, one request per Unit of Work; sessions (A) may come later
   as an opt-in.
2. Preconditions: **on by default** (an entity that was read carries its
   `dat_version`, and `update` / `delete` check it), in-process and over the
   server alike.
3. Transport: **HTTP/JSON**.

## The Unit of Work document

```json
{"v": 1, "ops": [
  {"op": "add", "type": "crm.Customer",
   "dat_id": "01920000-0000-7000-8000-000000000001",
   "fields": {"name": "Ada", "joined": {"$": "date", "v": "2026-12-05"}}},
  {"op": "update", "type": "crm.Order", "dat_id": "...", "fields": {...},
   "dat_version": 1152921504606846983},
  {"op": "delete", "type": "crm.Order", "dat_id": "...", "dat_version": 7},
  {"op": "restore", "type": "crm.Order", "dat_id": "..."},
  {"op": "execute", "store": "pg", "statement": "UPDATE ... $1", "params": [1]}
]}
```

- `ops` is a non-empty list, run in order in one Unit of Work; each op has
  exactly its keys, so a typo is an error, not an ignored key.
- `dat_version` (on `update`, `save`, `delete`) is the precondition: absent or
  `null` writes unchecked. It is the HLC value and passes 2**53, so a client
  in a language whose numbers are doubles must keep it as a 64-bit integer.
- Field values and parameters use the row payloads' tags (`uuid`, `decimal`,
  `bytes`, `date`, `datetime`, non-finite `float`, `map`). A reference field
  carries the target's `dat_id`; a type with valid time has `valid_from` /
  `valid_to` among its fields.
- Running a document needs the entity types by name: in Python
  `apply(uow, document, types)`, which raises `DocumentError` for an unknown
  type or field and lets repository errors (`VersionConflict`, ...) through.

## The entity schema file

Decided 2026-12-05: the server reads the entity types from a file, so it runs
without Python and trusts no type description from a client. The file is
generated from the application's `@entity` types:

```sh
rhizodat schema myapp.models --store pg=postgres --store graph=drevo \
    --store events=clickhouse --store lake=iceberg -o schema.json
```

`MODULE` takes every `@entity` of the module, `MODULE:CLASS` one type;
`--store NAME=KIND` names each store's kind. Each field's type comes from the
store adapter's own rules (the ones the native facade hands to the core), so
the server, the Python facades and Go all store an entity the same way. Field
types are a closed set per kind, since the server puts them into DDL; table
names are `[a-z][a-z0-9_]{0,62}`. The format (`rhizodat.core.schema` in
Python, `rhizodat_core::schema` in Rust) is pinned by
`conformance/entity_schema.json`. Regenerate the file when a type changes,
together with its migration.

## Entity documents in Rust

`rhizodat_units::entities::Entities` is the server's repository: built from
an `EntitySchema` and the stores it names (`PartStore`: PostgreSQL,
ClickHouse, drevo, Iceberg; each part's store must exist and be of the
schema's kind), it runs a `UnitDocument` as one meta-transaction:

- each operation reads what it needs (committed versions, and the document's
  own earlier writes), then buffers its parts; the rules are the Python
  reference's: `add` of an entity with versions is `Exists`, `update` /
  `delete` of one with no live version `NotFound`, `save` over a soft delete
  `Exists`, `restore` only of a soft delete within its window
  (`soft_delete.window_ms`, else the runner's default, 30 days);
- a `dat_version` locks the entity in PostgreSQL and drevo and is compared at
  once; the core compares again under the lock at stage, so of two writers of
  one version one commits and the other gets `Conflict` (tested with four
  concurrent writers). `Conflict` is not retried; other retryable aborts run
  the document again, up to `Options::attempts`;
- a field the type does not have is `Invalid`; a field left out is null (an
  in-process `@entity` would refuse a missing required field); a vector must
  have its dimensions; `valid_from` / `valid_to` must carry an offset and be
  in order;
- `execute` (native statements) is refused for now.

`Entities::get(type, dat_id, known_at)` reads the latest version, with the
parts of one meta-transaction (read again at an older time while stores are
still finishing one).

`Entities::versions(type, dat_id)` gives every committed version, oldest
first, soft deletes included: one per meta-transaction that wrote all of the
entity's parts. `Entities::list(type, filter, known_at)` gives the entities
whose latest version (known at `known_at`) is not a soft delete, ordered by
`dat_id`, optionally only those whose field equals a value
(`Some(("status", &RowValue::Str("reviewed".into())))`). It scans every
version of the part holding that field, so its cost grows with the type's
history; each match is then read as `get` reads it.

An entity whose identity is a natural key (a name, a content hash) takes
`rhizodat_core::identity::natural_id(type, key)` as its `dat_id`
(`rhizodat.core.identity.natural_id` in Python): UUIDv5 over the type and
the key, the same in every implementation (`conformance/natural_id.json`),
so a second `add` of the same key is `Exists`.

A caller without an async runtime wraps the entities in
`BlockingEntities::new(entities)`: the same calls (`install`, `run`, `get`,
`versions`, `list`), each blocking on the wrapper's own current-thread
runtime. Called from inside a runtime they return `EntityError::InRuntime`
instead of blocking it (use `Entities` there); dropping the wrapper is safe
anywhere.

Each store is a cargo feature of `rhizodat-units`: `postgres`, `clickhouse`,
`iceberg` and `drevo` (with its transport, `drevo-bolt` and/or
`drevo-embedded`). All but `drevo-embedded` are on by default. A tool that keeps its
entities in its own embedded drevo graph builds only that store:

```toml
rhizodat-units = { git = "https://github.com/ice1x/rhizodat", default-features = false, features = ["drevo-embedded"] }
```

That build has no Bolt, PostgreSQL, ClickHouse, Iceberg or Arrow client (CI
checks it with `cargo tree`), and `PartStore` has only its `Drevo` variant.
A schema part of a store kind that is not built is refused when `Entities`
is made.

## Running the server

```sh
rhizodat schema myapp.models --store pg=postgres --store graph=drevo -o schema.json
rhizodat-server --schema schema.json \
    --store pg=postgresql://app@db/app --store graph=drevo+bolt://graph:7687 \
    --journal postgresql://app@db/app --install
```

Each `--store` names a store of the schema with its DSN (the kind comes from
the schema); two stores or more need `--journal` (a PostgreSQL journal,
`dat_journal`), and with one, recovery runs every `--recovery-interval-ms`
over records older than `--stale-after-ms`. `--install` creates missing part
tables; without it the server expects them (installed by the application's
migrations). It listens on `127.0.0.1:8650` unless `--listen` says
otherwise; `--help` lists every option.

| Request | Answer |
|---|---|
| `POST /v1/units`, a Unit of Work document | `200 {"status": "committed", "dat_txn", "dat_tx_time"}`; `202` with `"pending"` when recovery finishes some branches |
| | `400 invalid_document`: not a document |
| | `409 version_conflict`, `conflict: {type, dat_id, expected, actual}`: reread and resend |
| | `422` `invalid` / `exists` / `not_found` / `not_restorable` / `aborted`: the request as sent will not succeed |
| | `503 unavailable` (`retryable: true`): a store is down or kept aborting; resend later |
| | `500 in_doubt` with `dat_txn`: the outcome is unknown until recovery; do not resend blindly |
| `GET /v1/entities/{type}/{dat_id}[?known_at=HLC]` | `200 {type, dat_id, dat_version, created, deleted, fields}` (tagged values; a soft delete has `deleted: true`); `404 not_found` / `unknown_type` |
| `GET /healthz` | `200 {"status": "ok"}` |
| `GET /metrics` | Prometheus text: `rhizodat_units_total{outcome=...}`, `rhizodat_recovery_*` |

`dat_version` and `dat_tx_time` are 64-bit integers past 2**53: a client must
not read them as doubles. A request is capped by `--max-body-bytes`
(16 MiB by default, `413` above it).
