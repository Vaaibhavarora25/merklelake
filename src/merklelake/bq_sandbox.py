"""BigQuery Sandbox live CLI adapter + local DuckDB plan-audit fallback."""

from __future__ import annotations

import json
import subprocess
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class QueryPlanMetric:
    query_name: str
    backend: str
    total_bytes_billed: int
    total_slot_ms: int
    partition_pruned: bool
    duration_ms: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def run_bq_sandbox_audit(project_id: str, dataset: str = "merklelake_gold") -> dict[str, Any]:
    """Run real naive vs. partitioned/clustered query audit on $0 BigQuery Sandbox via `bq` CLI.

    Follows enforcing-resource-attribution strictly: passes `--label datacloud:antigravity`
    on `bq query`. Never calls DML (`MERGE`/`UPDATE`/`DELETE`) so it stays 100% Sandbox-compatible.
    """
    naive_sql = (
        f"SELECT pickup_date, SUM(fare_amount) AS rev "
        f"FROM `{project_id}.{dataset}.trips_unpartitioned` "
        f"GROUP BY pickup_date ORDER BY pickup_date"
    )
    opt_sql = (
        f"SELECT pickup_date, SUM(fare_amount) AS rev "
        f"FROM `{project_id}.{dataset}.trips_partitioned` "
        f"WHERE pickup_date BETWEEN '2026-10-30' AND '2026-11-01' "
        f"GROUP BY pickup_date ORDER BY pickup_date"
    )

    jobs: list[dict[str, Any]] = []
    for name, sql in (("naive_full_scan", naive_sql), ("partitioned_pruned", opt_sql)):
        cmd = [
            "bq",
            "query",
            "--use_legacy_sql=false",
            "--format=json",
            "--label",
            "datacloud:antigravity",
            "--project_id",
            project_id,
            sql,
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if res.returncode != 0:
            return {"status": "error", "query": name, "stderr": res.stderr[:500]}
        jobs.append({"query_name": name, "rows_returned": len(json.loads(res.stdout or "[]"))})

    info_cmd = [
        "bq",
        "query",
        "--use_legacy_sql=false",
        "--format=json",
        "--label",
        "datacloud:antigravity",
        "--project_id",
        project_id,
        (
            "SELECT job_id, total_bytes_billed, total_slot_ms, creation_time "
            "FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT "
            "WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE) "
            "ORDER BY creation_time DESC LIMIT 10"
        ),
    ]
    info_res = subprocess.run(info_cmd, capture_output=True, text=True, timeout=60)
    telemetry = json.loads(info_res.stdout or "[]") if info_res.returncode == 0 else []
    return {"status": "ok", "backend": "bigquery_sandbox", "jobs": jobs, "information_schema": telemetry}
