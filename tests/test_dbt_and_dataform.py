import ast
from pathlib import Path


def test_airflow_dag_valid_python_and_pipeline_steps() -> None:
    dag_file = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "merklelake_migration_dag.py"
    src = dag_file.read_text(encoding="utf-8")
    tree = ast.parse(src)
    assert tree is not None
    assert "merklelake_delta_to_bigquery_migration" in src
    assert "merkle_parity_gate" in src


def test_dataform_sqlx_files_present() -> None:
    df_dir = Path(__file__).resolve().parents[1] / "dataform_merklelake"
    assert (df_dir / "workflow_settings.yaml").exists()
    assert (df_dir / "definitions" / "gold_daily_revenue.sqlx").exists()
    assert (df_dir / "definitions" / "sources.sqlx").exists()
