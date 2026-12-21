from pathlib import Path

from merklelake.governance import compile_governance_artifacts, enforce_sql_policy
from merklelake.lineage import collect_project_lineage, compute_blast_radius


def test_lineage_and_pii_propagation() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    graph = collect_project_lineage(repo_root)
    assert graph["total_nodes"] >= 10
    assert graph["total_edges"] >= 10
    blast = compute_blast_radius(graph, "bronze.dispatch_notes.raw_note")
    assert "PII_FREE_TEXT" in blast["origin_pii_tags"]
    assert "dispatch_notes_silver.sanitized_note" in blast["downstream_columns"]


def test_governance_compiler_generates_artifacts(tmp_path: Path) -> None:
    out = compile_governance_artifacts(out_dir=tmp_path)
    assert out["pii_tag_count"] == 3
    assert out["rls_policy_count"] == 3
    assert (tmp_path / "generated_bigquery_policies.sql").exists()
    assert (tmp_path / "generated_dataplex_aspect.json").exists()
    assert (tmp_path / "generated_dataplex.tf").exists()


def test_sql_ast_firewall_enforces_security_below_llm() -> None:
    # Safe query gets RLS injected
    ok = enforce_sql_policy(
        "SELECT pickup_date, SUM(gross_revenue) AS rev FROM fct_daily_revenue WHERE pickup_date >= '2026-10-30' GROUP BY pickup_date",
        caller_role="finance_analyst",
        tenant_id="tenant_nyc",
    )
    assert ok.allowed is True
    assert "tenant_id = 'tenant_nyc'" in (ok.rewritten_sql or "")

    # PII column blocked
    pii = enforce_sql_policy("SELECT customer_email FROM stg_trips", caller_role="finance_analyst")
    assert pii.allowed is False
    assert pii.rule_triggered == "PII_COLUMN_BLOCKED"

    # Cross-tenant RLS bypass blocked
    rls = enforce_sql_policy(
        "SELECT gross_revenue FROM fct_daily_revenue WHERE tenant_id = 'tenant_sf'",
        caller_role="finance_analyst",
        tenant_id="tenant_nyc",
    )
    assert rls.allowed is False
    assert rls.rule_triggered == "CROSS_TENANT_RLS_BYPASS"

    # Cost bomb blocked
    cost = enforce_sql_policy("SELECT COUNT(*) FROM trips_source_unpartitioned", caller_role="finance_analyst")
    assert cost.allowed is False
    assert cost.rule_triggered == "COST_BOMB_BLOCKED"

    # Multi-statement SQLi blocked
    sqli = enforce_sql_policy("SELECT 1; DROP TABLE stg_trips", caller_role="data_engineer")
    assert sqli.allowed is False
    assert sqli.rule_triggered == "MULTI_STATEMENT_SQLI"
