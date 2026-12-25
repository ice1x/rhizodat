# File imports

Load a CSV, TSV, JSON Lines or Parquet file (local or `s3://`, `gs://`;
compressed text files as they are) into a store, with the table's schema
inferred from the file:

```python
from rhizodat.ingest import import_file

report = import_file(dat, "s3://exports/sales-2026-10.csv", store="events",
                     table="sales", migrations="migrations", order_by=["order_id"])
report.rows, report.migration          # 120, 4
```

```
rhizodat import exports/moods.csv --store pg --table mood --migrations migrations --dry-run
```

- **Every row decides a column's type**, not the first one: the narrowest of
  `boolean`, `int64`, `float64`, `date`, `timestamp`, `timestamptz`, `string`
  that holds for all values (types widen `int64 → float64` and
  `date → timestamp`; any other mix is text). Leading zeros and numbers beyond
  64 bits stay text; `""`, `NULL`, `null` and `\N` are missing values (or
  `null_values=`); text with few distinct values is marked low-cardinality.
  `sample_rows=` trades certainty for speed.
- **A schema change is a migration.** A new table, or columns a wider export
  adds, is written as the next `NNNN_import_<table>.toml` in the migration
  directory, run and recorded like any other (with its time, for
  `schema_versions(as_of=)`). An import into a table that fits needs none.
- **The rows load as one unit** (the store's `Loads.load`): PostgreSQL copies
  in one transaction; ClickHouse fills a staging table and attaches its
  partitions (atomic per partition; `replace` exchanges the tables);
  Iceberg commits one table transaction. A failure halfway, the source's or
  the store's, leaves the table as it was. `replace=True` swaps the contents.
- S3 credentials come from the `AWS_*` environment or the URI
  (`s3://ACCESS:SECRET@bucket/key?endpoint_override=...`); the secret is
  masked wherever the source is shown.
- **What a text column means is a hint.** Rules name emails, phone numbers,
  IBANs (with their checksum), UUIDs and ISO country and currency codes when
  at least 90 % of the first 1000 values match (`ImportPlan.hints`, the
  dry run, `--json` under `"semantic"`). Emails, phone numbers and IBANs are
  personal data: the CLI warns about them. Nothing is blocked or changed, and
  every hint says what produced it (`rules`); `rhizodat-ontology` gets the
  hints as context.

```
  email    string  email (100% of 30 values, rules), personal data
  country  string  country_code (100% of 30 values, rules)
warning: personal data in email, phone: check where it may go
```

A column the rules leave unnamed (a share of junk, national phone formats)
can be named by an optional classifier: `--semantic-model` (or
`plan_import(..., semantic_model=load_model())`). It is a logistic regression
over statistics of the values (lengths, character classes, the share each rule
matches), shipped as JSON weights, so predicting needs no extra package and its
hints name it (`rhizodat-semantic@1`). On 600 held-out synthetic columns
(`labelled_columns`, six locales, up to 8 % junk):

| | accuracy | precision | recall |
|---|---|---|---|
| rules | 0.912 | 0.989 | 0.907 |
| model | 0.997 | 1.000 | 0.996 |
| rules, then the model | 0.988 | 0.990 | 0.996 |

The set is synthetic and drawn like the training set, so these are upper
bounds for real exports. Retrain with the `semantic-ml` extra
(scikit-learn, faker): `python -m rhizodat.ingest.semantic_model --out
model.json` prints the same comparison.

## Graphs from RDF

An RDF file (Turtle, N-Triples, N3, JSON-LD, RDF/XML, OWL) goes into a graph
store such as drevo:

```python
from rhizodat.ingest import import_graph

report = import_graph(dat, "world.ttl", store="graph")
report.nodes, report.edges
```

```
rhizodat import world.ttl --store graph --dry-run
```

- Each resource is a node keyed by its IRI (its title in drevo), with the base
  label `Resource` and every `rdf:type` as a further label (the class's local
  name). A blank node is keyed `_:<id>`.
- A literal value is a property named after its predicate's local name; values
  in several languages are a list. Integers, floats, booleans and text keep
  their type; dates, times and decimals are stored as their exact text.
- A link to another resource is an edge typed after its predicate
  (`ex:lives-in` → `lives_in`); a local name two vocabularies share keeps them
  apart with their prefixes (`a_name`, `b_name`).
- Everything is written in one transaction (the store's `LoadsGraphs`): a
  failure halfway writes nothing. Nodes and edges are merged, so a second
  import of a revised file updates values instead of duplicating.
- A graph has no schema to migrate, so a graph import writes no migration.

## Graphs from several tables

Exported tables (CSV, TSV, JSON Lines, Parquet) become one graph, with the
references between them inferred from their columns:

```python
from rhizodat.ingest import import_tables_graph

report = import_tables_graph(
    dat, {"customers": "customers.csv", "orders": "orders.csv"}, store="graph"
)
[(r.table, r.column, r.target, r.coverage, r.accepted) for r in report.relationships]
```

```
rhizodat relate customers.csv orders.csv order_lines.csv --store graph --dry-run
+ orders.customer_id -> customers.id  100/100
+ order_lines.order_id -> orders.id  300/300
- payments.order_ref -> orders.id  47/50
would load 450 nodes, 400 edges -> graph
```

- A table's key is a column with no missing and no repeated value (`id`,
  else `<table>_id`, else the first such column), or the one given
  (`keys=` / `--key TABLE=COLUMN`).
- A column refers to a table when its name says so: without `_id` or `_ref`
  it is the table's name in the singular (`customer_id` → `customers`); an id
  column naming no table refers to its own table (`manager_id` in
  `employees`). Matching values alone are not enough, since quantities 1..5
  match ids 1..5 completely.
- A reference is accepted when at least `min_coverage` (0.95) of its values
  are keys of the target; every candidate is reported with how many matched,
  so orphans in an export show as a near miss. Relationships can also be
  given by hand.
- Rows become nodes labelled after their table (`order_lines` →
  `OrderLine`), keyed `<table>:<key>`; references become edges named after
  the column (`customer_id` → `customer`). All of it loads in one
  transaction. Tables are read into memory: this is for exports of
  moderate size.

References named after a role (`owner`, `assignee` → `people`) or a relation
(`parent` → the same table) escape the name rule, and one coverage threshold
does not fit every table. `--rank` (or `rank_relationships(tables,
load_model())`) scores every column whose values meet a table's keys
instead, from its name and its values together (coverage, how much of the
target it reaches, whether the values look like quantities), and says which
features drove each score:

```
rhizodat relate people.csv bugs.csv --store graph --dry-run --rank
+ bugs.owner -> people.id  40/40  score 1.00 (role_names_people +5.3, quantity_name +2.6, target_reach +2.2)
- bugs.owner -> bugs.id  40/40  score 0.21 (quantity_name +2.6, coverage +1.5, name_contains -1.5)
- bugs.votes -> people.id  40/40  score 0.05 (target_reach +2.4, quantity_name -2.2, coverage +1.5)
- bugs.votes -> bugs.id  40/40  score 0.00 (quantity_name -2.2, coverage +1.5, name_contains -1.5)
```

Each push is in log-odds: `votes` is named like a quantity, which outweighs
its values all being people ids.

A relationship is accepted from `--min-score` (0.5), for the best target of
its column only (ids 1..n of two tables overlap); a person still reviews
the dry run before loading. The ranker is a logistic regression shipped as
JSON weights (`rhizodat-relate@1`), so scoring needs no extra package; on 240
held-out synthetic schemas (misnamed references, orphans, missing values,
quantity columns among the key range) it reaches precision 0.999 and recall
0.987, against the name rule's 0.996 and 0.537. The schemas are drawn like
the training ones, so these are upper bounds. Retrain with the `relate-ml`
extra: `python -m rhizodat.ingest.relate_model --out ranker.json`.
