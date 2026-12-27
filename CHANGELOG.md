# Changelog

## Unreleased

- drevo: reads on embedded drevo run in a READ transaction with the timeout,
  as over Bolt: a write or a procedure with outside effects is refused before
  it runs and a query past `timeout_s` stops (ice1x/drevo#853). An unknown
  prepared gid over Bolt is told by its error code, no longer by the message
  (ice1x/drevo#590); a server without that code is no longer supported.
- drevo 0.0.115: the Rust engine and drevo-py (from `v0.0.109`) and the test
  server image (from 0.0.90). The compose healthcheck asks `/ready`: since
  0.0.111 `/health` answers while the server is still starting.
- Recipes: CPU models on the test scenarios, as examples run by the test
  suite (#141): duplicate bugs (MiniLM + `similar`), bug priority (TF-IDF +
  logistic regression), telemetry anomalies (ClickHouse
  `seriesDecomposeSTL` / `seriesOutliersDetectTukey`, Isolation Forest),
  demand forecast (statsforecast AutoETS, written back as rows), task slip
  risk (gradient boosting on the blocked-by graph) and a chapter's cast
  (spaCy). Each reads its data as of a moment and prints its metric.
- rhizodat-embed-local, a new package: CPU embedders run with ONNX Runtime,
  `rhizodat_embed_local:MiniLM` (English) and
  `rhizodat_embed_local:MultilingualE5` (multilingual), 384 dimensions,
  weights at pinned Hugging Face commits named in `model`. Recall@k against
  `HashEmbedder`, speed and memory measured in the embeddings guide (#137).
- rhizodat-ontology: `propose --prefilter` (`propose(..., ranker=)`) settles
  the candidates the relationship ranker scores outside a band (0.05-0.95)
  locally and asks the model only about the rest, with 5 sample rows instead
  of 20; each relationship says whether the ranker or the model proposed it,
  `rejected` lists the ranker's rejections, provenance records the ranker,
  the band and the tokens used. `python -m rhizodat_ontology.bench` measures
  it (offline: prompt 56 % shorter, 4164 → 257 candidates for the model,
  settled decisions agree with the labels). Prompt version 3 (#140).
- An optional ranker for inferred relationships
  (`rhizodat.ingest.relate_model`, `rhizodat relate --rank`): scores every
  column whose values meet a table's keys from names and values, finds
  references named after roles and relations, and reports the features that
  drove each score; shipped as JSON weights (`rhizodat-relate@1`), trained
  with the new `relate-ml` extra. The name rule stays the default (#136).
- Table names in irregular and -es plurals are read in the singular:
  `person_id` refers to `people`, `address_id` to `addresses`, and a `people`
  table's rows are labelled `Person`.
- An optional classifier for semantic column types
  (`rhizodat.ingest.semantic_model`, `--semantic-model`): names columns the
  rules leave unnamed; shipped as JSON weights (`rhizodat-semantic@1`),
  trained and compared with the rules through the new `semantic-ml` extra
  (scikit-learn, faker). Dates written as text are no longer phone numbers
  to the rules (#139).
- Imports name what text columns mean, as hints: email, phone, IBAN
  (checksum), UUID, ISO country and currency codes (`rhizodat.ingest.semantic`,
  `ImportPlan.hints`), with a confidence and their source. The CLI shows them
  and warns about personal data; `rhizodat-ontology` passes them to the model
  (prompt version 2). Nothing is changed by a hint (#139).
- Guide: point-in-time training data from `known_at` reads, with
  `examples/training_data.py`, which measures the leak of training on the
  latest versions (#138).
- drevo (the embedded engine in `rhizodat-drevo` and `drevo-py`) is pinned by
  release tag, `v0.0.109`, instead of a commit no branch points at any more;
  a Rust build on the same tag shares one drevo with rhizodat (#146).
- `natural_id(type, key)` in `rhizodat_core::identity` and
  `rhizodat.core.identity`: a `dat_id` from a natural key (UUIDv5), pinned by
  `conformance/natural_id.json`. Rust: `BlockingEntities`, the entity calls
  for a caller without an async runtime (#146).
- Rust: `Entities::versions(type, dat_id)` (every version, oldest first) and
  `Entities::list(type, filter, known_at)` (the current entities of a type,
  optionally where a field equals a value), over every store kind (#146).
- `rhizodat-units` has a cargo feature per store (`postgres`, `clickhouse`,
  `iceberg`, `drevo-bolt`, `drevo-embedded`; all but the last on by default),
  and `rhizodat-drevo` puts its Bolt client behind a default `bolt` feature.
  Entities over one embedded drevo store build with
  `--no-default-features --features drevo-embedded`, without any other
  store's client (#146).
- Hardening after an audit for typical AI-agent defects (catalogued in the
  `rust-ai-slop` knowledge graph):
  - `rhizodat-server` no longer shuts down at start when a signal handler
    cannot be registered (a failed `ctrl_c()` used to read as the signal).
  - Errors keep their cause: `EntityError` gains `Part`, `Value`,
    `UnknownType` and `Internal` and implements `source()`, `UnitError`
    implements `Display` and `Error`, and the server's `start` / `serve`
    return a typed `ServerError` instead of `String`. A clock or id failure
    answers `500 internal` instead of `503`.
  - A part's store and spec are bound in one value, so no lookup or
    `unreachable!` stands between them.
  - `rhizodat_core::rows::to_json` (the tagged form as a JSON value).
  - Tests: the twelve copies of the DSN helper become the dev crate
    `rhizodat-testenv`, which fails a service-backed test instead of
    skipping it under `CI` or `RHIZODAT_REQUIRE_SERVICES`.
- Version preconditions (the first step of server mode, decided in
  `docs/development/server.md`): entities carry `dat_version`, the
  `dat_tx_time` of the version they were read at (and written at, on the
  instance a write returns). `update` / `save` of an instance with a
  `dat_version`, and `delete(..., expected_version=...)`, raise the new
  `rhizodat.VersionConflict` instead of overwriting a newer version.
  PostgreSQL (`pg_advisory_xact_lock`, held until `COMMIT PREPARED`) and drevo
  (a write on the latest version node) serialise writers of one entity, so the
  check also holds under concurrency; ClickHouse, Iceberg and the native facade
  compare only for now. New optional branch capability `LocksParts`.
  **Behaviour change:** updating an instance read before someone else's write
  now fails instead of silently replacing that write.
- The native facade checks versions in the Rust core too: PostgreSQL and drevo
  units buffer a lock (`lock_part(spec, dat_id, expected=...)`) that the core
  takes at stage, before the Unit of Work's writes, and under which it compares
  the latest committed version again; a mismatch fails the commit with
  `rhizodat_native.VersionConflictError` (an `AbortedError`, never retryable),
  raised as `rhizodat.VersionConflict`. The lock key is the Python adapter's,
  so the two facades serialise each other's writers.
- Go: `Entity.DatVersion`, `ErrVersionConflict` / `*VersionConflictError`,
  and `DeleteVersion`; `Update` and `Save` of a read entity check its version,
  and the core checks it again under the lock at commit (new C functions
  `rhizodat_unit_postgres_lock_part` / `rhizodat_unit_drevo_lock_part`; an
  aborted outcome carries `conflict`). **Behaviour change:** as in Python,
  updating an entity read before someone else's write now fails.
- A Unit of Work as a document (server mode, step 2): `rhizodat.core.document`
  turns entity writes (`add`, `update`, `save`, `delete`, `restore`) and native
  statements (`execute`) into versioned JSON with tagged values, so a whole
  transaction can travel in one request, and `apply(uow, document, types)` runs
  one in a Unit of Work. The Rust core reads and writes the same format
  (`rhizodat_core::document`); `conformance/unit_document.json` pins it for
  both.
- The entity schema file (server mode, step 3, decided: the server reads entity
  types from a file): `rhizodat schema MODULE[:CLASS] --store NAME=KIND`
  writes it from `@entity` types, with each field typed by the store adapter's
  own rules; `rhizodat.core.schema` and `rhizodat_core::schema` read and write
  it, and `conformance/entity_schema.json` pins it (closed field types per
  store kind, table names, references, vectors, valid time, soft delete).
- Entity documents in Rust (server mode, step 3): `rhizodat_units::entities`
  runs a Unit of Work document's entity operations (`add`, `update`, `save`,
  `delete`, `restore`) over the stores the entity schema file names, as one
  meta-transaction retried while it aborts retryably: the Python reference's
  repository rules (exists, not found, soft delete with its window, valid
  time, vectors) and the version precondition with the PostgreSQL and drevo
  locks, so two writers of one version cannot both win. `Entities::get` reads
  an entity's latest version (known at a moment). Native `execute` statements
  are not run by it yet.
- `rhizodat-server` (server mode, step 3): HTTP/JSON over the entity runner.
  `rhizodat-server --schema FILE --store NAME=DSN... [--journal DSN]` serves
  `POST /v1/units` (a Unit of Work document; `409` with the current version on
  a version conflict, `422` for a refused operation, `503` when worth
  retrying), `GET /v1/entities/{type}/{dat_id}[?known_at=]`, `/healthz` and
  Prometheus `/metrics`; with a journal, recovery runs in the background.
  `--install` creates the parts' tables. Not yet published as a binary.

## 0.3.0 — entity repositories in Go

The Go package (in this repository, not in the wheels; still a preview) gets
entity repositories over every shipped store, with references, valid time and
types shared with the Python facade. The Python packages get a fix and drevo
0.0.90 for the tests and the embedded build.

- drevo 0.0.90 (from 0.0.86): the test server image and the embedded drevo
  pin (drevo-py and `rhizodat-drevo`'s `embedded` feature). The server now
  honours the READ access mode `read_only` already asked for
  (ice1x/drevo#825): an MCP read is refused a write or a procedure with
  outside effects (`drevo.extract.*`, `drevo.events.post`, `drevo.tx.*`)
  before it runs, instead of relying on the rollback. Embedded drevo still has
  no access mode. 0.0.90 also makes a prepare conflict per record, like a
  commit.
- Docs: `drevo.events.post` inside an MCP read posts nothing (drevo publishes
  an event only when its transaction commits, and the read is rolled back);
  the MCP guide said it ran inside the transaction without saying so.
- Go (preview): references between entities (`rhizodat.Ref[T]`, `RefTo`;
  linked in drevo like Python's `Ref`) and valid time (embed
  `rhizodat.Validity`; reads `AsOf` a moment among the versions known at
  `KnownAt`). A type declared alike in Go and Python is shared: a test writes
  from each facade and reads from the other (CI's go job now installs the
  Python facade for it).
- Go (preview): entity parts in Iceberg (`rhizodat_iceberg_store_*_part`,
  `rhizodat_unit_iceberg_*_part`), in the store's `PartsNamespace` (`dat` by
  default), so an entity repository spans every shipped store.
- Go (preview): entity parts in ClickHouse (`rhizodat_clickhouse_store_*_part`,
  `rhizodat_unit_clickhouse_*_part`; `rhizodat-units`' ClickHouse store now
  carries a unit's parts into the commit), so an entity repository spans
  ClickHouse too.
- Go (preview): entity parts in drevo (`rhizodat_drevo_store_*_part`,
  `rhizodat_unit_drevo_*_part`), so an entity repository spans PostgreSQL and
  drevo stores in one meta-transaction. `PartColumn` has a `Reference` flag
  (use keyed literals), and `Unit.WritePart` / `ErasePart` / `OwnPart` take any
  `PartStore`.
- Go (preview): entity repositories over PostgreSQL stores. An entity type is
  a struct embedding `rhizodat.Entity` with fields tagged
  `rhizodat:"field,store=name"`; `NewRepository[T]` adds, reads (as known at
  a moment), updates, saves, deletes (hard or soft), restores, purges and
  lists the history of entities, each write one meta-transaction, in the
  Python facade's tables. `Repository.In(unit)` works inside a unit of work.
- Go (preview): entity parts in a PostgreSQL store, through new C ABI
  functions (`rhizodat_postgres_store_install_part`, `_read_part`,
  `_part_history`, `_part_versions`, `_expired_parts`, and
  `rhizodat_unit_postgres_write_part`, `_erase_part`, `_own_part`): a part
  is written in a unit of work and read back as known at a transaction time,
  in the Python facade's layout. The entity repository in Go builds on them.
- Embedded drevo (drevo-py and the Rust `embedded` feature) is pinned at the
  drevo 0.0.86 tag (from a 0.0.43-era commit): like the server, it now fences
  only the writes that overlap a prepared branch, and a test checks that a
  write elsewhere commits meanwhile. An embedded query still cannot be stopped
  by `timeout_s`.
- The test suite runs against drevo 0.0.86 (from 0.0.43), which enforces the
  Bolt transaction timeout: a test now checks that a heavy read through
  `read_only(..., timeout_s=)` ends and the server keeps serving, and that a
  read-only query cannot resolve a prepared branch (drevo refuses `drevo.tx.*`
  inside a transaction). 0.0.86 requires credentials (`DREVO_AUTH`; the test
  DSN carries them) and fences only the writes that overlap a prepared
  branch's, so the fence tests write to the same nodes.
- Fix: `EntityMapping.refs` named a forward reference's target as written
  (`Ref["Person"]` gave `Person`, not the declared `types.Person`); it now
  resolves to the declared name once the class exists in the module. The
  names as written are `written_refs`.

## 0.2.1 — fixes and a hardened MCP server

Fixes and security hardening of the Python packages; the C ABI and the Go
package (in this repository, not in the wheels) are new and still a preview.

- Fix: an `iceberg` migration's `add_partition` with an unknown transform
  (`"fortnight"`, `"bucket[x]"`) failed with pyiceberg's unrelated message (or
  its own exception type); it now says `unknown transform '...'`.
- Fix: a PostgreSQL store or journal given a schema that does not exist yet
  created its tables in `public` (the search path falls back to it), where
  every such journal met the others. `install` and opening the journal now
  create the schema first, on both facades. A store with a schema also names
  its `dat_applied` with it, so a store not yet installed fails instead of
  writing its commit markers into another store's `dat_applied` in `public`.
- Security: rhizodat-MCP's `query` is bounded in time too:
  `RHIZODAT_MCP_QUERY_TIMEOUT_S` (default 30) reaches the store as
  `read_only(..., timeout_s=)`; PostgreSQL (`statement_timeout`),
  ClickHouse (`max_execution_time`) and drevo from 0.0.86 (the Bolt
  transaction timeout) stop the query. An older drevo and embedded drevo
  cannot stop a running query (a heavy Cypher read can exhaust the server),
  documented. A drevo `read_only` asks for a READ Bolt session; until drevo
  honours it (ice1x/drevo#825) the rollback cannot undo a procedure's effects
  outside the graph (LLM calls), documented.
- Security: rhizodat-MCP's `query` no longer reads a whole result into memory.
  `ReadOnlyQueries.read_only` takes `limit`, and every store stops reading
  there (PostgreSQL streams and cancels the query, ClickHouse
  `max_result_rows`, drevo and Iceberg cut the result); an endless query
  returns. An adapter that implements `read_only` should accept `limit`.
- Security: the ClickHouse adapter escapes a backtick in a table name.
- certifi 2026.10.23 in the lock (PYSEC-2026-4320).
- The C ABI's first step: `crates/rhizodat-ffi` (`librhizodat_ffi`, a static
  library with a cbindgen header) and the Go package in `go/` over it (cgo):
  the calling conventions and UUIDv7 ids; stores and meta-transactions follow.
- Go: PostgreSQL stores, the PostgreSQL journal and meta-transactions
  (`Coordinator.Commit`, `Transactional`, `*AbortedError` / `*InDoubtError`).
  `crates/rhizodat-units` holds the native stores' unit of work for both
  bindings.
- Go: ClickHouse and drevo stores (`Execute`, `Unit.InsertClickHouse`,
  `Unit.Run`) and the drevo journal; one meta-transaction over PostgreSQL,
  ClickHouse and drevo.
- Go: Iceberg stores (`OpenIceberg`, `CreateTable` / `RunOperations`, `Scan`,
  `Unit.Append`). The native core runs the `create_namespace` and
  `create_table` operations of `iceberg` migration steps itself
  (`rhizodat_iceberg::schema`).
- The cloud-operations scenario in Go (`go/cloudops_test.go`): the reference
  for a Go program over the four stores.

## 0.2.0 — the native core's gaps closed

The native core's gaps listed after the MVP are closed (the limits that remain
are in `docs/adapters/stores.md`), and the cloud-operations scenario replaces
the CBT journal:

- AWS Glue catalogs for Iceberg on both facades:
  `iceberg+glue://<region>?warehouse=s3://bucket/prefix`, the `rhizodat[glue]`
  extra (boto3) for the Python facade, `iceberg-catalog-glue` in the native core.
- Native facade, PostgreSQL rows (`uow.store(name).insert`): a list goes to an
  array or a `json(b)` column, a map to `json(b)` (they were refused).
- Native facade, PostgreSQL `execute`: `numeric` columns come back as `Decimal`
  with their scale, and a `Decimal` or an `int` binds to a `numeric` parameter,
  exactly (a binary codec in `rhizodat-postgres`, no float on the way).
- Native facade, Iceberg: partitioned tables are written, one file per
  partition of the default spec (they were refused at stage). A staged
  `DataFile` keeps its partition values in the spec's order through the journal,
  where a JSON object loses its key order.
- The CBT journal scenario is replaced by **cloud operations** over all four
  stores (`tests/scenarios/test_cloud_ops.py`): resources in PostgreSQL, their
  dependencies in drevo, telemetry in ClickHouse, raw API requests in Iceberg.
  A journal for one person fits in SQLite and was a poor case for the package.

## 0.1.0 — the MVP

The v0.1 roadmap is complete. Since 0.1.0a1:

- **Five end-to-end scenarios** in `tests/scenarios/` (a CBT journal, a bug
  tracker, an ERP with valid time, an IT task manager, a story editor), each run
  on the Python facade and on the native facade and closed with the same data
  worked from both in turn. They are the reference for how an application uses
  the package.
- **The shipped stores and their limits**: one documentation page per store and
  per facade with every known limit (`docs/adapters/stores.md`).
- Packaging: `rhizodat[native]` pins the Rust core to the package version;
  the `Release` workflow builds the wheels for Linux and macOS on x86_64 and
  arm64 from a `v*` tag.

## 0.1.0a1 — proof of concept

The first public pre-release. One API over PostgreSQL, ClickHouse,
[drevo](https://github.com/ice1x/drevo) and Apache Iceberg:

- **Meta-transactions**: a Unit of Work across several stores commits atomically
  (two-phase commit where the store has it, journaled one-phase application
  after the decision where it does not), with retries and crash recovery.
- **Bitemporal repositories**: every version of an entity is kept, with
  transaction time and valid time; reads `as_of` / `known_at`, history.
- **Entities over several stores**: an entity's parts may live in different
  stores and are written in one meta-transaction.
- **Migrations**: one TOML format for every store, the history in the journal.
- **Imports**: files into stores with schema inference (`rhizodat import`).
- **An MCP server** (`rhizodat-mcp`) and an adapter contract kit
  (`rhizodat[testing]`) for adapter authors.
- **The core in Rust**, opt-in: `pip install 'rhizodat[native]'` adds
  `rhizodat_native`, whose stores, journal, coordinator and recovery run the
  same protocol with no Python on the path; the Python package stays the
  executable specification, and both pass one conformance suite.

Known limits are listed per adapter in the documentation. Feedback on this
release: open an issue with the "Feedback on the proof of concept" template.
