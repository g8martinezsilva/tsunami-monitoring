"""Sensitivity of the Tsunami Relevance Level to its parameters (final project).

The relevance level (src/gold_indicators.py) depends on three choices made in Workshop 1: the magnitude
bands, the shallow-depth limit and the radius used to find earlier tsunamis nearby. This script scores
the same USGS catalog (2010-2025, M >= 6) again with one parameter changed at a time and reports the two
Workshop 1 validation measures for every variant:

- recall: tsunami-linked earthquakes rated MODERATE or higher (%), higher is better;
- high_rate_not_linked: earthquakes without a linked tsunami rated HIGH or higher (%), lower is better.

The inputs are the ones of the Gold DAG: Silver Parquet and the cross-source links in PostgreSQL. Run it
in the Airflow image (PySpark and Java) with the database up:

    docker compose up -d db
    docker compose run --rm --no-deps -e CONNECTION_CHECK_MAX_COUNT=0 airflow-scheduler \
        python -m src.sensitivity

The table is written to datalake_gold/sensitivity/relevance_sensitivity_<stamp>.csv.
"""

import copy
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

log = logging.getLogger(__name__)

RAISED = ["MODERATE", "HIGH", "OFFICIAL ALERT"]
HIGH = ["HIGH", "OFFICIAL ALERT"]


def variants(rules):
    """(parameter, value shown, rules) for the baseline and each one-at-a-time change."""
    def changed(**updates):
        new = copy.deepcopy(rules)
        new.update(updates)
        return new

    bands = sorted(rules["magnitude_points"])
    shifted = lambda delta: [[round(lower + delta, 1), points] for lower, points in bands]  # noqa: E731
    yield "baseline", "-", rules
    for delta in (-0.5, 0.5):
        yield "magnitude bands", f"{delta:+.1f}", changed(magnitude_points=shifted(delta))
    for depth in (50, 100):
        yield "shallow depth (km)", str(depth), changed(shallow_depth_km=depth)
    for radius in (200, 500):
        yield "history radius (km)", str(radius), changed(history_radius_km=radius)


def validation(scored, settings):
    """Workshop 1 measures over the FDSN catalog of the historical period (same filter as Gold)."""
    from pyspark.sql import functions as F

    from src.gold_indicators import in_historical_period

    catalog = scored.where((F.col("source") == "usgs_fdsn") & in_historical_period(F.col("event_time"), settings))
    row = catalog.agg(
        F.sum(F.col("tsunami_linked").cast("long")).alias("linked"),
        F.sum((~F.col("tsunami_linked")).cast("long")).alias("not_linked"),
        F.sum((F.col("tsunami_linked") & F.col("relevance_level").isin(RAISED)).cast("long")).alias("linked_raised"),
        F.sum((~F.col("tsunami_linked") & F.col("relevance_level").isin(HIGH)).cast("long")).alias("not_linked_high"),
        F.sum(F.col("relevance_level").isin(RAISED).cast("long")).alias("raised"),
    ).first()
    linked, not_linked = row.linked or 0, row.not_linked or 0
    return {
        "earthquakes": linked + not_linked,
        "tsunami_linked": linked,
        "rated_moderate_or_higher": row.raised or 0,
        "recall_pct": round(100.0 * (row.linked_raised or 0) / linked, 2) if linked else None,
        "high_rate_not_linked_pct": round(100.0 * (row.not_linked_high or 0) / not_linked, 2) if not_linked else None,
    }


def relevance_sensitivity(current, links, rules, settings):
    """One row per variant with its validation measures."""
    from src.gold_indicators import tsunami_relevance

    rows = []
    for parameter, value, variant in variants(rules):
        scored = tsunami_relevance(current, links, variant)
        rows.append({"parameter": parameter, "value": value, **validation(scored, settings)})
        log.info("sensitivity %s %s: %s", parameter, value, rows[-1])
    return pd.DataFrame(rows)


def main():
    import psycopg2

    from src.config import load_gold_settings, load_relevance_rules
    from src.gold import REJECTED, consolidate, discover_silver, read_silver
    from src.gold_context import read_database_context
    from src.gold_indicators import context_frames
    from src.log_setup import configure
    from src.spark_session import get_spark

    configure()
    silver_dir = os.environ.get("SILVER_DIR", "datalake_silver")
    out_dir = Path(os.environ.get("GOLD_DIR", "datalake_gold")) / "sensitivity"
    dsn = os.environ.get("AIRFLOW_CONN_TSUNAMI_DB") or os.environ["TSUNAMI_DSN"]
    with psycopg2.connect(dsn) as connection:
        context = read_database_context(connection)
    spark = get_spark("tsunami-relevance-sensitivity")
    try:
        frames = context_frames(spark, context)
        current = {}
        with TemporaryDirectory(prefix="tsunami-sensitivity-") as scratch:
            for topic, files in discover_silver(silver_dir).items():
                if topic in ("earthquakes", "tsunami_events") and files and topic != REJECTED:
                    frame = read_silver(spark, topic, files, Path(scratch) / topic)
                    if frame is not None:
                        current[topic] = consolidate(frame, topic).persist()
            table = relevance_sensitivity(current, frames["links"], load_relevance_rules(), load_gold_settings())
    finally:
        spark.stop()
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"relevance_sensitivity_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.csv"
    table.to_csv(path, index=False)
    log.info("sensitivity table written to %s", path, extra={"event": "sensitivity_written", "path": str(path)})
    print(table.to_string(index=False))


if __name__ == "__main__":
    main()
