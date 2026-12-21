"""Execute live $0 BigQuery Sandbox audit and save real INFORMATION_SCHEMA telemetry."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

PROJECT_ID = "turnkey-antler-467515-i3"
DATASET = "merklelake_gold"
LABEL = "datacloud:antigravity"
DATA_PARQUET = Path("data/synth/trips_source.parquet")
OUT_JSON = Path("benchmarks/bq_plan_audit.json")


def _env() -> dict[str, str]:
    env = dict(os.environ)
    existing = env.get("CLOUDSDK_METRICS_ENVIRONMENT", "").strip()
    env["CLOUDSDK_METRICS_ENVIRONMENT"] = (
        f"{existing} datacloud.antigravity" if existing else "datacloud.antigravity"
    )
    return env


def _run(cmd: list[str], allow_fail: bool = False) -> subprocess.CompletedProcess[str]:
    print(">>", " ".join(cmd[:8]), ("..." if len(cmd) > 8 else ""))
    res = subprocess.run(cmd, env=_env(), capture_output=True, text=True, timeout=180, shell=True)
    if res.returncode != 0 and not allow_fail:
        print("STDOUT:", res.stdout[:1000])
        print("STDERR:", res.stderr[:1500])
        raise RuntimeError(f"Command failed (rc={res.returncode}): {cmd}")
    return res


def main() -> int:
    # 1. Create dataset (ignore if already exists)
    mk_res = _run(
        ["bq", "mk", "--dataset", "--location=US", "--label", LABEL, f"{PROJECT_ID}:{DATASET}"],
        allow_fail=True,
    )
    if mk_res.returncode != 0 and "Already Exists" not in (mk_res.stdout + mk_res.stderr):
        print("MK warning:", mk_res.stdout, mk_res.stderr)

    # 2. Load 500,000-row Parquet into trips_unpartitioned
    print("Loading 500K-row Parquet into BigQuery Sandbox...")
    _run(
        [
            "bq",
            "load",
            "--source_format=PARQUET",
            "--replace",
            "--label",
            LABEL,
            f"--project_id={PROJECT_ID}",
            f"{DATASET}.trips_unpartitioned",
            str(DATA_PARQUET),
        ]
    )

    # 3. Create partitioned + clustered table (DDL — 100% Sandbox compatible)
    ddl = (
        f"CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET}.trips_partitioned` "
        "PARTITION BY DATE(pickup_ts_utc) "
        "CLUSTER BY tenant_id, pu_zone_id AS "
        "SELECT trip_id, tenant_id, vendor_id, pickup_ts_utc, pickup_date, pu_zone_id, "
        "CAST(fare_amount_cents AS NUMERIC) / 100 AS fare_amount, "
        "CAST(tip_amount AS NUMERIC) AS tip_amount "
        f"FROM `{PROJECT_ID}.{DATASET}.trips_unpartitioned`"
    )
    print("Creating partitioned + clustered table...")
    _run(
        [
            "bq",
            "query",
            "--use_legacy_sql=false",
            "--label",
            LABEL,
            f"--project_id={PROJECT_ID}",
            ddl,
        ]
    )

    # 4. Run TWO uncached queries with distinct unique job IDs
    import uuid

    tag = uuid.uuid4().hex[:8]
    naive_job = f"ml_naive_{tag}"
    opt_job = f"ml_opt_{tag}"

    naive_sql = (
        f"SELECT pickup_date, tenant_id, COUNT(*) AS trips, ROUND(SUM(fare_amount), 2) AS rev "
        f"FROM `{PROJECT_ID}.{DATASET}.trips_unpartitioned` "
        "WHERE DATE(pickup_ts_utc) = '2026-11-01' AND tenant_id = 'tenant_nyc' "
        "GROUP BY 1, 2"
    )
    opt_sql = (
        f"SELECT pickup_date, tenant_id, COUNT(*) AS trips, ROUND(SUM(fare_amount), 2) AS rev "
        f"FROM `{PROJECT_ID}.{DATASET}.trips_partitioned` "
        "WHERE DATE(pickup_ts_utc) = '2026-11-01' AND tenant_id = 'tenant_nyc' "
        "GROUP BY 1, 2"
    )

    print("Running naive full-scan query...")
    naive_res = _run(
        [
            "bq",
            "query",
            "--nouse_cache",
            "--use_legacy_sql=false",
            "--format=json",
            "--label",
            LABEL,
            f"--job_id={naive_job}",
            f"--project_id={PROJECT_ID}",
            naive_sql,
        ]
    )
    print("Running partitioned + clustered query...")
    opt_res = _run(
        [
            "bq",
            "query",
            "--nouse_cache",
            "--use_legacy_sql=false",
            "--format=json",
            "--label",
            LABEL,
            f"--job_id={opt_job}",
            f"--project_id={PROJECT_ID}",
            opt_sql,
        ]
    )

    # 5. Extract real INFORMATION_SCHEMA.JOBS_BY_PROJECT telemetry
    info_sql = (
        "SELECT job_id, total_bytes_processed, total_bytes_billed, total_slot_ms, "
        "TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS duration_ms, cache_hit "
        "FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT "
        f"WHERE job_id IN ('{naive_job}', '{opt_job}') "
        "ORDER BY job_id"
    )
    print("Querying INFORMATION_SCHEMA.JOBS_BY_PROJECT...")
    info_res = _run(
        [
            "bq",
            "query",
            "--use_legacy_sql=false",
            "--format=json",
            "--label",
            LABEL,
            f"--project_id={PROJECT_ID}",
            info_sql,
        ]
    )
    rows = json.loads(info_res.stdout or "[]")
    by_id = {r["job_id"]: r for r in rows}
    naive_m = by_id.get(naive_job, {})
    opt_m = by_id.get(opt_job, {})

    nb = int(naive_m.get("total_bytes_processed", 0))
    ob = int(opt_m.get("total_bytes_processed", 0))
    reduction_pct = round(100.0 * (1.0 - (ob / nb)), 1) if nb else 0.0

    audit = {
        "backend": "Google BigQuery Sandbox ($0, live)",
        "project_id": PROJECT_ID,
        "dataset": DATASET,
        "rows_loaded": 500_000,
        "naive_unpartitioned": {
            "job_id": naive_job,
            "total_bytes_processed": nb,
            "total_bytes_billed": int(naive_m.get("total_bytes_billed", 0)),
            "total_slot_ms": int(naive_m.get("total_slot_ms", 0)),
            "duration_ms": int(naive_m.get("duration_ms", 0)),
            "result": json.loads(naive_res.stdout or "[]"),
        },
        "partitioned_clustered": {
            "job_id": opt_job,
            "total_bytes_processed": ob,
            "total_bytes_billed": int(opt_m.get("total_bytes_billed", 0)),
            "total_slot_ms": int(opt_m.get("total_slot_ms", 0)),
            "duration_ms": int(opt_m.get("duration_ms", 0)),
            "result": json.loads(opt_res.stdout or "[]"),
        },
        "bytes_processed_reduction_pct": reduction_pct,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(audit, indent=2), encoding="utf-8")
    print(json.dumps(audit, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
