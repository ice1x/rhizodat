"""Recipe: anomalies in cloud telemetry, inside ClickHouse and with Isolation Forest.

Six hosts report CPU, memory and latency every hour for a week, with a daily
rhythm. Two kinds of trouble are planted: CPU spikes, and hours whose latency is
high while CPU and memory look normal. ClickHouse finds the spikes where the
data lives: ``seriesDecomposeSTL`` removes the daily rhythm and
``seriesOutliersDetectTukey`` flags what is left. A spike-free latency jump
hides in no single series' shape, so an Isolation Forest (scikit-learn) learns
the three together from the first five days and scores the last two.
"""

import math
import random

from _stores import CLICKHOUSE, JOURNAL
from sklearn.ensemble import IsolationForest

from rhizodat import Rhizodat

HOSTS, HOURS, TRAIN_HOURS = [f"web-{n}" for n in range(1, 7)], 168, 120
TABLE = "example_telemetry"

rng = random.Random(5)
spikes: set[tuple[str, int]] = set()
slow: set[tuple[str, int]] = set()
rows = []
for host in HOSTS:
    spike_hours = rng.sample(range(24, HOURS), 2)
    slow_hours = rng.sample(range(TRAIN_HOURS, HOURS), 1)
    for hour in range(HOURS):
        load = 40 + 20 * math.sin(2 * math.pi * hour / 24) + rng.gauss(0, 2)
        cpu, mem = load, 30 + 0.5 * load + rng.gauss(0, 1.5)
        latency = 80 + 1.5 * load + rng.gauss(0, 4)
        if hour in spike_hours:
            cpu += 40
            spikes.add((host, hour))
        if hour in slow_hours:
            latency += 120
            slow.add((host, hour))
        rows.append({"host": host, "hour": hour, "cpu": cpu, "mem": mem, "latency_ms": latency})

with Rhizodat(stores={"ops": CLICKHOUSE}, journal=JOURNAL) as dat:
    ops = dat.store("ops")
    ops.execute(
        f"CREATE TABLE IF NOT EXISTS {TABLE} (host String, hour UInt32, cpu Float64,"
        " mem Float64, latency_ms Float64, dat_txn UUID, dat_tx_time Int64)"
        " ENGINE = MergeTree ORDER BY (host, hour)"
    )
    ops.execute(f"TRUNCATE TABLE {TABLE}")
    with dat.unit_of_work() as uow:
        uow.store("ops").insert(TABLE, rows)

    # 1. Inside ClickHouse: each host's CPU without its daily rhythm, then Tukey's fences.
    by_host = f"""
        SELECT host, i - 1 AS hour FROM (
            SELECT host, arrayMap(p -> p.2, arraySort(groupArray((hour, cpu)))) AS series,
                   seriesOutliersDetectTukey(seriesDecomposeSTL(series, 24)[3]) AS score
            FROM {TABLE} GROUP BY host
        )
        ARRAY JOIN score, arrayEnumerate(score) AS i
        WHERE score > 0
    """
    flagged = {(r["host"], int(r["hour"])) for r in ops.execute(by_host)}
    print(f"ClickHouse STL + Tukey: {len(flagged & spikes)} of {len(spikes)} CPU spikes,"
          f" {len(flagged - spikes)} other hours flagged")  # fmt: skip

    # 2. Isolation Forest on the three metrics: fit on the first days, score the rest.
    data = list(ops.execute(f"SELECT host, hour, cpu, mem, latency_ms FROM {TABLE}"))
    known = [r for r in data if r["hour"] < TRAIN_HOURS and (r["host"], r["hour"]) not in spikes]
    new = [r for r in data if r["hour"] >= TRAIN_HOURS]
    forest = IsolationForest(n_estimators=200, contamination=0.02, random_state=0)
    forest.fit([[r["cpu"], r["mem"], r["latency_ms"]] for r in known])
    verdict = forest.predict([[r["cpu"], r["mem"], r["latency_ms"]] for r in new])
    odd = {(r["host"], r["hour"]) for r, v in zip(new, verdict, strict=True) if v == -1}
    later_spikes = {s for s in spikes if s[1] >= TRAIN_HOURS}
    print(
        f"Isolation Forest on the last {HOURS - TRAIN_HOURS} hours: {len(odd & slow)} of"
        f" {len(slow)} slow hours, {len(odd & later_spikes)} of {len(later_spikes)} spikes,"
        f" {len(odd - slow - later_spikes)} other hours flagged"
    )
