# Examples

The scripts in [`examples/`](https://github.com/ice1x/rhizodat/tree/main/examples)
run as they are against the compose stack (`docker compose --profile clickhouse
up -d --wait`), and the test suite runs every one of them, so what is shown here
works. Point them at other stores with `RHIZODAT_PG`, `RHIZODAT_CLICKHOUSE`,
`RHIZODAT_GRAPH` and `RHIZODAT_JOURNAL`.

## One entity across two stores

```python
--8<-- "examples/quickstart.py"
```

## A Unit of Work with native statements

```python
--8<-- "examples/transactions.py"
```

## Valid time and transaction time

```python
--8<-- "examples/bitemporal.py"
```

## Point-in-time training data

Features as known at the decision, labels from later; the latest versions leak
the label (see [the guide](guide/training-data.md)).

```python
--8<-- "examples/training_data.py"
```

## Schema migrations

`examples/migrations/0001_tasks.toml`:

```toml
--8<-- "examples/migrations/0001_tasks.toml"
```

```python
--8<-- "examples/migrate.py"
```

## Importing a CSV with its schema inferred

```python
--8<-- "examples/import_csv.py"
```

## Recipes: CPU models on the scenarios

Models put on top of rhizodat data, one per test scenario. They are examples,
not library code: each trains (or extracts) on data read as of a moment, so the
future does not leak in, states its metric, and runs on a CPU in seconds. The
data is synthetic and seeded; the numbers below are what the scripts print, so
take them as a demonstration, not a benchmark. Dependencies: scikit-learn,
statsforecast, spaCy with `en_core_web_sm`, and `rhizodat-embed-local`.

| scenario | recipe | model | measured |
|---|---|---|---|
| bug tracker | duplicate bugs | all-MiniLM-L6-v2 + `similar` | 39 of 40 duplicates found (hashing: 10) |
| bug tracker | priority at report time | TF-IDF + logistic regression | macro-F1 0.93 (always "low": 0.18) |
| cloud ops | telemetry anomalies | ClickHouse STL + Tukey; Isolation Forest | 12 of 12 spikes; 5 of 6 slow hours |
| ERP | demand per SKU | statsforecast AutoETS | MAE 4.2, 6 % of demand (seasonal naive: 4.3) |
| task manager | will a task slip | gradient boosting on the blocked-by graph | ROC AUC 0.95 |
| story editor | cast of each chapter | spaCy `en_core_web_sm` | precision 0.92, recall 0.92 |

The priority and slip recipes also train on the latest data, to show the leak:
triage edits urgent titles, re-planning adds blockers to slipped tasks, so a
model trained on the latest versions looks better offline (0.95, accuracy
0.99) than it is when it runs (0.57, accuracy 0.71).

### Duplicate bugs

```python
--8<-- "examples/duplicate_bugs.py"
```

### Bug priority at report time

```python
--8<-- "examples/bug_priority.py"
```

### Telemetry anomalies in ClickHouse

```python
--8<-- "examples/telemetry_anomalies.py"
```

### Demand forecast per SKU

```python
--8<-- "examples/demand_forecast.py"
```

### Will a task slip

```python
--8<-- "examples/task_slip.py"
```

### The cast of each chapter

```python
--8<-- "examples/story_characters.py"
```
