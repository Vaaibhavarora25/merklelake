"""Cloud Composer / Airflow 2.10 DAG orchestrating the merklelake migration pipeline."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:
    DAG = None  # type: ignore[assignment]
    BashOperator = None  # type: ignore[assignment]

DEFAULT_ARGS = {
    "owner": "merklelake",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

DAG_ID = "merklelake_delta_to_bigquery_migration"
PIPELINE_STEPS = [
    ("pyspark_medallion_ingest", "python3 spark_jobs/ingest_medallion_iceberg.py"),
    ("dbt_build_and_test", "dbt build --project-dir dbt_merklelake --profiles-dir dbt_merklelake"),
    ("merkle_parity_gate", "merklelake parity --data-dir data/synth"),
    ("compile_dataplex_governance", "merklelake govern --out governance"),
    ("adk_mcp_redteam_eval", "merklelake eval --repo-root ."),
]

if DAG is not None and BashOperator is not None:
    with DAG(
        dag_id=DAG_ID,
        default_args=DEFAULT_ARGS,
        description="Idempotent PySpark -> Iceberg/dbt -> Merkle Parity -> Dataplex Governance -> ADK Eval",
        schedule="@daily",
        start_date=datetime(2026, 12, 1),
        catchup=False,
        tags=["merklelake", "migration", "bigquery", "governance"],
    ) as dag:
        prev = None
        for task_id, cmd in PIPELINE_STEPS:
            op = BashOperator(task_id=task_id, bash_command=cmd)
            if prev is not None:
                prev >> op
            prev = op
