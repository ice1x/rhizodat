# Point-in-time training data

A model that decides something at a moment may only learn from what was known
at that moment. Data that is edited later (a ticket re-triaged, a customer
re-scored, a price corrected) leaks the future into training: the offline
metric goes up, and the model is worse in production than it looked. Feature
stores exist to avoid this. rhizodat keeps every version with the time it was
known, so the same repository gives both sides:

- **features**: `get(dat_id, known_at=decision_time)`, the entity exactly as it
  was known when the decision was made;
- **labels**: from a later moment, for example `history(dat_id)`, every version
  since.

## Example: will a closed bug be reopened?

The decision is made when a bug is closed. Bugs that come back are triaged
again and escalated to high severity, so the latest versions carry the label
in a feature. The example trains the simplest model (the majority label per
severity) three ways and prints:

```text
200 bugs, 80 reopened
point-in-time features: accuracy 0.68
latest versions: accuracy 0.87 offline, 0.68 at close time
```

Trained and evaluated on the latest versions, the model looks 19 points
better than it is: at close time it sees the severity as it was then, and is
no better than the point-in-time model.

```python
--8<-- "examples/training_data.py"
```

## Doing it on real data

- Record the decision time of every example (here `closed_at`; usually a
  timestamp on the entity or an event), and read features with
  `known_at` set to it. A type with valid time takes `as_of` as well: what held
  then, as known then.
- Take labels only from versions after the decision time.
- Split training and evaluation by decision time, not at random, so the
  evaluation set lies after the training set as production will.
- `known_at` reads go through the same parts as `get`, so a feature from
  ClickHouse or drevo is as of the same moment as one from PostgreSQL.
