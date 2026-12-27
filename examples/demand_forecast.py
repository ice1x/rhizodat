"""Recipe: demand per SKU forecast with statsforecast, written back as rows.

An ERP books each SKU's daily demand; returns arrive days later and correct the
day they belong to. On the planning day the forecast may only learn from the
demand known then (``known_at``), not from corrections booked afterwards.
AutoETS with a weekly season forecasts the next two weeks per SKU and is
measured against the demand that followed and a seasonal naive forecast (the
same weekday a week earlier). The forecasts go back into the store as rows,
each with the model that made it.
"""

import random
from datetime import UTC, date, datetime, timedelta

import pandas as pd
from _stores import PG
from statsforecast import StatsForecast
from statsforecast.models import AutoETS, SeasonalNaive

from rhizodat import Rhizodat, entity

SKUS, DAYS, HORIZON = ["SKU-A", "SKU-B", "SKU-C", "SKU-D"], 84, 14
START = date(2026, 9, 1)
MODEL = "statsforecast-AutoETS(season=7)"


@entity(stores={"pg": ["sku", "day", "qty"]}, name="recipes.Demand")
class Demand:
    sku: str
    day: date
    qty: int


@entity(stores={"pg": ["sku", "day", "qty", "model"]}, name="recipes.Forecast")
class Forecast:
    sku: str
    day: date
    qty: float
    model: str


rng = random.Random(9)
with Rhizodat(stores={"pg": PG}) as dat:
    demand, forecasts = dat.repository(Demand), dat.repository(Forecast)
    booked: dict[tuple[str, int], Demand] = {}
    with dat.unit_of_work():
        for s, sku in enumerate(SKUS):
            for d in range(DAYS):
                weekly = [1.0, 1.1, 1.1, 1.2, 1.4, 0.7, 0.5][d % 7]
                qty = (40 + 10 * s + 0.2 * d) * weekly + rng.gauss(0, 3)
                row = Demand(sku=sku, day=START + timedelta(days=d), qty=max(0, round(qty)))
                demand.add(row)
                booked[sku, d] = row
    planned_at = datetime.now(UTC)
    cutoff = DAYS - HORIZON  # the planning day: what came before is history

    with dat.unit_of_work():  # later: returns correct past days, before and after the cutoff
        for row in booked.values():
            if rng.random() < 0.15:
                row.qty = max(0, row.qty - rng.randint(5, 15))
                demand.update(row)

    def series(known_at: datetime | None) -> pd.DataFrame:
        rows = [demand.get(r.dat_id, known_at=known_at) for r in booked.values()]
        return pd.DataFrame(
            [{"unique_id": r.sku, "ds": pd.Timestamp(r.day), "y": float(r.qty)} for r in rows if r]
        )

    history = series(planned_at)
    history = history[history["ds"] < pd.Timestamp(START + timedelta(days=cutoff))]
    actual = series(None)
    actual = actual[actual["ds"] >= pd.Timestamp(START + timedelta(days=cutoff))]

    sf = StatsForecast(models=[AutoETS(season_length=7), SeasonalNaive(season_length=7)], freq="D")
    predicted = sf.forecast(df=history, h=HORIZON).merge(actual, on=["unique_id", "ds"])

    def mae(column: str) -> float:
        return float((predicted[column] - predicted["y"]).abs().mean())

    with dat.unit_of_work():
        for r in predicted.itertuples():
            forecasts.add(Forecast(sku=r.unique_id, day=r.ds.date(), qty=r.AutoETS, model=MODEL))

    mean = float(actual["y"].mean())
    print(f"{len(SKUS)} SKUs, {cutoff} days of history, {HORIZON} days forecast")
    print(f"AutoETS: MAE {mae('AutoETS'):.1f} ({mae('AutoETS') / mean:.0%} of mean demand)")
    print(f"seasonal naive: MAE {mae('SeasonalNaive'):.1f}")
    print(f"{len(predicted)} forecast rows written by {MODEL}")
