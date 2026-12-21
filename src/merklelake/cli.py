"""Command-line interface for merklelake."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from merklelake.agent import GovernedDataOpsAgent
from merklelake.bq_sandbox import run_bq_sandbox_audit
from merklelake.dataset import generate_lakehouse_dataset
from merklelake.eval_harness import run_eval_suite
from merklelake.governance import compile_governance_artifacts
from merklelake.lineage import collect_project_lineage
from merklelake.mcp_server import MerkleLakeMCPRegistry, run_stdio_server
from merklelake.parity import (
    detect_pii_in_free_text,
    reconcile_parquet_tables,
    verify_cdc_idempotency,
)
from merklelake.transpiler import run_migration_corpus


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="merklelake", description="Lakehouse Migration, Merkle Parity & Governed-AI Control Plane")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_gen = sub.add_parser("generate", help="Generate reproducible NYC-Taxi-schema Parquet dataset.")
    p_gen.add_argument("--out", default="data/synth")
    p_gen.add_argument("--rows", type=int, default=500_000)
    p_gen.add_argument("--seed", type=int, default=42)
    p_gen.add_argument("--no-faults", action="store_true")

    p_tr = sub.add_parser("transpile", help="Transpile 12-query Databricks/Snowflake corpus to BigQuery SQL.")
    p_tr.add_argument("--data-dir", default="data/synth")

    p_par = sub.add_parser("parity", help="Run partition Merkle XOR parity + CDC + PII checks.")
    p_par.add_argument("--data-dir", default="data/synth")

    p_lin = sub.add_parser("lineage", help="Build sqlglot column-level lineage & PII propagation DAG.")
    p_lin.add_argument("--repo-root", default=".")

    p_gov = sub.add_parser("govern", help="Compile Unity Catalog YAML -> Dataplex/BigQuery DDL & Terraform.")
    p_gov.add_argument("--out", default="governance")

    p_ev = sub.add_parser("eval", help="Run 30-case golden + adversarial red-team ADK/MCP eval.")
    p_ev.add_argument("--repo-root", default=".")

    p_mcp = sub.add_parser("mcp", help="Run stdio MCP JSON-RPC 2.0 server.")
    p_mcp.add_argument("--repo-root", default=".")

    p_bq = sub.add_parser("bq-audit", help="Run live $0 BigQuery Sandbox naive vs partitioned audit.")
    p_bq.add_argument("--project", required=True)
    p_bq.add_argument("--dataset", default="merklelake_gold")

    args = parser.parse_args(argv)
    if args.cmd == "generate":
        m = generate_lakehouse_dataset(args.out, rows=args.rows, seed=args.seed, inject_faults=not args.no_faults)
        print(json.dumps(m.to_dict(), indent=2))
    elif args.cmd == "transpile":
        d = Path(args.data_dir)
        out = run_migration_corpus(str(d / "trips_source.parquet"), str(d / "payments_cdc.parquet"))
        print(json.dumps(out, indent=2))
    elif args.cmd == "parity":
        d = Path(args.data_dir)
        rep = reconcile_parquet_tables(d / "trips_source.parquet", d / "trips_target_faulty.parquet")
        cdc = verify_cdc_idempotency(d / "payments_cdc.parquet")
        pii = detect_pii_in_free_text(d / "dispatch_notes.parquet")
        print(json.dumps({"parity": rep.to_dict(), "cdc": cdc, "pii": pii}, indent=2))
    elif args.cmd == "lineage":
        print(json.dumps(collect_project_lineage(args.repo_root), indent=2))
    elif args.cmd == "govern":
        res = compile_governance_artifacts(out_dir=args.out)
        print(json.dumps({"pii_tag_count": res["pii_tag_count"], "rls_policy_count": res["rls_policy_count"], "out": args.out}, indent=2))
    elif args.cmd == "eval":
        lin = collect_project_lineage(args.repo_root)
        reg = MerkleLakeMCPRegistry(lineage_graph=lin)
        agent = GovernedDataOpsAgent(reg)
        print(json.dumps(run_eval_suite(agent), indent=2))
    elif args.cmd == "mcp":
        run_stdio_server(collect_project_lineage(args.repo_root))
    elif args.cmd == "bq-audit":
        print(json.dumps(run_bq_sandbox_audit(args.project, args.dataset), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
