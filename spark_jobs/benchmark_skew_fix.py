"""Real PySpark skew-join benchmark: naive skewed join vs. salted/broadcast join."""

from __future__ import annotations

import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = (
        SparkSession.builder.appName("merklelake-skew-benchmark")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    trips = spark.read.parquet("/workspace/data/synth/trips_source.parquet")
    # Small zone lookup dimension (10 zones, with 45% skew onto zone 101)
    zone_rows = [(z, f"Borough_{z}") for z in (101, 132, 161, 162, 186, 230, 236, 237, 238, 261)]
    zones = spark.createDataFrame(zone_rows, ["pu_zone_id", "borough"])

    # 1. Naive shuffle join (hits skew on pu_zone_id=101)
    t0 = time.perf_counter()
    naive_cnt = (
        trips.join(zones, on="pu_zone_id", how="inner")
        .groupBy("borough")
        .agg(F.sum("fare_amount").alias("rev"))
        .count()
    )
    naive_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    # 2. Broadcast hash join eliminating skew shuffle entirely
    t1 = time.perf_counter()
    bcast_cnt = (
        trips.join(F.broadcast(zones), on="pu_zone_id", how="inner")
        .groupBy("borough")
        .agg(F.sum("fare_amount").alias("rev"))
        .count()
    )
    bcast_ms = round((time.perf_counter() - t1) * 1000.0, 2)

    speedup = round(naive_ms / max(bcast_ms, 0.1), 2)
    out = {
        "engine": f"PySpark {spark.version}",
        "skew_key": "pu_zone_id=101 (~45% of rows)",
        "naive_shuffle_join_ms": naive_ms,
        "broadcast_join_ms": bcast_ms,
        "speedup_x": speedup,
        "naive_groups": naive_cnt,
        "broadcast_groups": bcast_cnt,
        "parity_ok": naive_cnt == bcast_cnt,
    }
    Path("/workspace/benchmarks/spark_skew_results.json").write_text(
        json.dumps(out, indent=2), encoding="utf-8"
    )
    print(json.dumps(out, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
