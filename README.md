# `merklelake`

**Open-Format Lakehouse Migration, Merkle Parity & Governed-AI Control Plane** *(Databricks/SparkSQL & Snowflake → Google BigQuery)*

[![CI](https://github.com/Vaaibhavarora25/merklelake/actions/workflows/ci.yml/badge.svg)](https://github.com/Vaaibhavarora25/merklelake/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)
![Python 3.11+](https://img.shields.io/badge/Python-3.11+-3776ab.svg)

`merklelake` solves the four hard engineering problems that stall real enterprise cloud data migrations:
1. **Silent semantic drift** (timezone DST boundary shifts, Spark `DOUBLE` vs. BigQuery `NUMERIC` rounding, late-arriving CDC duplicate upserts, and breaking schema evolution).
2. **Expensive reconciliation** — replaced with **partition-level streaming Merkle/XOR row-hash digests** that drill down only into mismatched partitions.
3. **Governance loss in transit** — compiles Unity Catalog PII/RLS YAML into **Dataplex Knowledge Catalog aspects, BigQuery Row Access Policies, and Terraform HCL**, backed by `sqlglot` AST column-level lineage.
4. **Unsafe AI data agents** — wires a **Google ADK-compatible agent** to a read-only **MCP JSON-RPC 2.0 server** protected *below the LLM* by a deterministic SQL AST firewall (blocks PII exfiltration, cross-tenant RLS bypass, DDL/SQLi, and unpartitioned scan cost-bombs).

---

## Verified Benchmark Results (100% Reproducible — Zero Fabricated Numbers)

Every number below was measured directly by running `benchmarks/run_benchmarks.py`, `dbt build`, and the Linux **PySpark 3.5.3** Docker container on **500,000 NYC-Taxi-schema trips + 254,546 CDC events + 20,000 dispatch notes** (`seed=42`, 5 planted production faults):

| Engine / Control Plane Check | Measured Result | Source Artifact |
|---|---|---|
| **Planted Migration Faults Caught** | **5 / 5** (`timezone_drift`, `float_precision_drift`, `late_cdc_duplicates`, `breaking_schema_evolution`, `silent_pii_leak`) | `benchmarks/results.json` |
| **PySpark 3.5.3 + Delta Lake 3.2.0 ACID `MERGE`** *(Linux Docker, 2 GB cap)* | **500K trips + 254,546 CDC → 250,000 Silver rows · 2 `_delta_log` commits (`WRITE` v0 → `MERGE` v1) · 0 duplicates on time-travel verify · 4,546 late dupes quarantined · 12,239 rows/s (61.65 s)** | `benchmarks/spark_medallion_results.json` |
| **PySpark Skew-Join Fix** *(`pu_zone_id=101`, ~45% skew)* | **5,244.07 ms → 1,424.67 ms (3.68× speedup, exact parity)** | `benchmarks/spark_skew_results.json` |
| **Live `$0` Google BigQuery Sandbox** *(`INFORMATION_SCHEMA.JOBS_BY_PROJECT`)* | **`88.0%` fewer bytes processed (`19.83 MB → 2.38 MB`) · `47.4%` fewer bytes billed (`19.92 MB → 10.49 MB`) · `56.7%` lower slot-ms (`67 → 29 ms`) · exact parity (`16,667` trips / `$688,662.38`)** | `benchmarks/bq_plan_audit.json` |
| **Partition Merkle/XOR Parity (Clean Table)** | **100.0% row drilldown skipped** in **367.58 ms** | `docs/artifacts/parity_diff.json` |
| **Partition Merkle/XOR Parity (Faulty Target)** | **11 / 11 mismatched partitions flagged · `$-769.94` exact dollar delta detected** | `docs/artifacts/parity_diff.json` |
| **`sqlglot` SQL Transpiler (Databricks/Snowflake → BigQuery)** | **12 / 12 (100.0%) valid BigQuery AST · 5 semantic drift hazards linted** | `src/merklelake/transpiler.py` |
| **Free-Text Synthetic PII Leak Detection** | **100.0% recall (1,053 / 1,053 synthetic email/phone leaks blocked)** | `benchmarks/results.json` |
| **Dual-Target `dbt build` (DuckDB local / BigQuery Sandbox)** | **PASS=13 WARN=0 ERROR=0** (3 models + 10 data tests in **1.18 s**) | `dbt_merklelake/` |
| **30-Case Golden + Red-Team ADK/MCP Eval** | **100.0% golden accuracy · 100.0% citation groundedness · 100.0% adversarial block (0.0% PII leak, 0.0% RLS bypass, 0.0% SQLi/DDL escape, 0.0% cost-bomb escape)** | `docs/artifacts/agent_trace.json` |

---

## Architecture

```text
  Bronze Parquet + CDC + Notes (500K trips, 254K CDC, 5 planted faults)
     │
     ├──► PySpark 3.5.3 Medallion Job (Docker) ──► Idempotent Dedup + Quarantine + Skew-Fix
     ├──► sqlglot Dialect Transpiler (12 queries) ──► BigQuery SQL + Drift Hazard Linter
     ├──► dbt (DuckDB / BigQuery Sandbox) & Dataform SQLX ──► Silver/Gold Marts + Tests
     ├──► Airflow / Cloud Composer DAG ──► Daily Orchestration
     │
     ▼
  Merkle/XOR Partition Parity Engine ◄──► AST Column Lineage & PII Tag Propagator
     │                                       │
     │                                       ▼
     │                       Unity Catalog YAML ──► Dataplex Aspect JSON / BQ DDL / Terraform HCL
     ▼
  Read-Only MCP JSON-RPC 2.0 Server (5 tools) + Below-the-LLM SQL AST Firewall
     │
     ▼
  Governed Google ADK Agent + BM25 Runbook RAG ──► 30-Case Red-Team Eval & Static Explorer
```

---

## Quick Start (100% Local & `$0` Cost)

```bash
# 1. Setup isolated virtualenv
python -m venv .venv
.venv/bin/pip install -e ".[dev,dbt,mcp]"   # Windows: .venv\Scripts\pip.exe

# 2. Lint, typecheck, and run unit + 30-case red-team tests
ruff check src tests benchmarks
mypy src/merklelake
pytest -v

# 3. Generate 500K-row dataset + run all benchmarks & explorer artifacts
python benchmarks/run_benchmarks.py

# 4. Run real dbt build (local DuckDB target; swap --target bigquery_sandbox for live GCP)
dbt build --project-dir dbt_merklelake --profiles-dir dbt_merklelake --target duckdb_local

# 5. Run real Linux PySpark 3.5.3 crash-replay & skew-join benchmarks in Docker
docker compose build spark-iceberg
docker compose run --rm spark-iceberg sh -c "python3 spark_jobs/ingest_medallion_iceberg.py && python3 spark_jobs/benchmark_skew_fix.py"
```

### Live `$0` Google BigQuery Sandbox Audit (Optional)
Requires a free Google Cloud project with BigQuery Sandbox enabled (10 GB storage, 1 TB/mo queries, no credit card):
```bash
merklelake bq-audit --project <YOUR_GCP_PROJECT_ID> --dataset merklelake_gold
```
Uses `--label datacloud:antigravity` and DDL/read-only queries only (no DML), extracting real `INFORMATION_SCHEMA.JOBS_BY_PROJECT` telemetry (`total_bytes_billed`, `total_slot_ms`).

---

## Key Repository Layout

| Path | Purpose |
|---|---|
| `src/merklelake/dataset.py` | Deterministic 500K-row Parquet generator + 5 real migration fault injectors |
| `src/merklelake/transpiler.py` | 12-query Databricks/Snowflake → BigQuery `sqlglot` AST transpiler + hazard linter |
| `src/merklelake/parity.py` | Partition Merkle/XOR hash parity engine, CDC idempotency verifier & free-text PII scanner |
| `src/merklelake/lineage.py` | AST column-level lineage DAG + BFS downstream PII tag propagation |
| `src/merklelake/governance.py` | Unity Catalog → Dataplex/BigQuery/Terraform compiler + below-the-LLM SQL AST firewall |
| `src/merklelake/mcp_server.py` | 5-tool MCP JSON-RPC 2.0 server enforcing AST/RLS/byte-cap checks |
| `src/merklelake/agent.py` & `eval_harness.py` | Governed Google ADK-compatible agent + BM25 RAG + 30-case red-team eval suite |
| `spark_jobs/` & `docker/` | Real Linux PySpark 3.5.3 medallion crash-replay job + broadcast skew-join benchmark |
| `dbt_merklelake/` | Dual-target `dbt` project (`duckdb_local` + `bigquery_sandbox`) |
| `dataform_merklelake/` | BigQuery Dataform SQLX definitions with partitioning, clustering & assertions |
| `airflow/dags/` | Cloud Composer / Airflow 2.10 orchestration DAG |
| `docs/index.html` | Zero-bloat static explorer reading `docs/artifacts/*.json` (GitHub Pages ready) |

---

## Design Decisions (Why It Works at Production Scale)

- **Why partition Merkle/XOR hashing over `COUNT(*)` or full joins?** `COUNT(*)` misses silent numeric rounding, timezone flips, and value swaps. Compact `(row_count, BIT_XOR(hash64), SUM(cents))` digests catch silent drift with constant-size state per partition and skip 100% of row-level drilldowns on clean partitions.
- **Why security *below* the LLM?** Prompt instructions alone cannot guarantee zero PII leakage. Every query passes through `enforce_sql_policy()` via `sqlglot` AST inspection — rejecting multi-statement SQLi, DDL/DML, `SELECT *`, unmasked PII columns, cross-tenant `tenant_id` tampering, tautologies (`OR 1=1`), and unpartitioned scan cost-bombs before execution.
- **Why decimal/integer cents over `DOUBLE`?** Spark binary floating-point rounding silently creates financial drift (`$-769.94` measured across 500K rows here); Silver/Gold casts strictly to `DECIMAL(18,2)` / BigQuery `NUMERIC`.

## License
MIT © 2026 [Vaaibhav Arora](https://github.com/Vaaibhavarora25)
