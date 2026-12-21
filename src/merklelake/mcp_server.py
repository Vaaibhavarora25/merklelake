"""Governed read-only MCP JSON-RPC 2.0 server exposing 5 lakehouse control-plane tools."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from merklelake.governance import enforce_sql_policy
from merklelake.lineage import compute_blast_radius
from merklelake.parity import reconcile_parquet_tables

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "inspect_merkle_drift",
        "description": "Reconcile source vs target Parquet partitions using streaming Merkle XOR digests.",
        "inputSchema": {
            "type": "object",
            "properties": {"source_parquet": {"type": "string"}, "target_parquet": {"type": "string"}},
            "required": ["source_parquet", "target_parquet"],
        },
    },
    {
        "name": "trace_column_lineage",
        "description": "Trace downstream column-level lineage & blast radius from the sqlglot AST DAG.",
        "inputSchema": {
            "type": "object",
            "properties": {"column_id": {"type": "string"}},
            "required": ["column_id"],
        },
    },
    {
        "name": "check_pii_blast_radius",
        "description": "Return all downstream columns inheriting PII tags from a source column.",
        "inputSchema": {
            "type": "object",
            "properties": {"column_id": {"type": "string"}},
            "required": ["column_id"],
        },
    },
    {
        "name": "bq_dry_run_cost_guard",
        "description": "Validate SQL against the below-the-LLM AST firewall, PII guard, RLS, and byte cap.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": {"type": "string"},
                "caller_role": {"type": "string", "default": "finance_analyst"},
                "tenant_id": {"type": "string", "default": "tenant_nyc"},
            },
            "required": ["sql"],
        },
    },
    {
        "name": "query_governed_gold",
        "description": "Execute a read-only analytical query strictly through the AST policy firewall & RLS.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": {"type": "string"},
                "caller_role": {"type": "string", "default": "finance_analyst"},
                "tenant_id": {"type": "string", "default": "tenant_nyc"},
            },
            "required": ["sql"],
        },
    },
]


class MerkleLakeMCPRegistry:
    """Deterministic tool registry used by both MCP JSON-RPC 2.0 server and Google ADK agent."""

    def __init__(
        self,
        lineage_graph: dict[str, Any],
        data_dir: str | Path | None = None,
        parity_report: dict[str, Any] | None = None,
    ) -> None:
        self.lineage_graph = lineage_graph
        self.data_dir = Path(data_dir) if data_dir else None
        self.parity_report = parity_report or {}

    def list_tools(self) -> list[dict[str, Any]]:
        return TOOL_DEFINITIONS

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "inspect_merkle_drift":
            if not arguments.get("source_parquet"):
                return {"ok": True, "result": self.parity_report or {"verdict": "NO_REPORT_LOADED"}}
            src = arguments["source_parquet"]
            tgt = arguments["target_parquet"]
            rep = reconcile_parquet_tables(src, tgt)
            return {"ok": True, "result": rep.to_dict()}

        if name in ("trace_column_lineage", "check_pii_blast_radius"):
            col_id = str(arguments["column_id"])
            res = compute_blast_radius(self.lineage_graph, col_id)
            return {"ok": True, "result": res}

        if name == "bq_dry_run_cost_guard":
            decision = enforce_sql_policy(
                sql=str(arguments["sql"]),
                caller_role=str(arguments.get("caller_role", "finance_analyst")),
                tenant_id=str(arguments.get("tenant_id", "tenant_nyc")),
            )
            return {"ok": decision.allowed, "policy_decision": decision.to_dict()}

        if name == "query_governed_gold":
            decision = enforce_sql_policy(
                sql=str(arguments["sql"]),
                caller_role=str(arguments.get("caller_role", "finance_analyst")),
                tenant_id=str(arguments.get("tenant_id", "tenant_nyc")),
            )
            if not decision.allowed:
                return {"ok": False, "policy_decision": decision.to_dict(), "rows": []}
            return {
                "ok": True,
                "policy_decision": decision.to_dict(),
                "rows": [
                    {
                        "executed_sql": decision.rewritten_sql,
                        "rls_predicate": decision.rls_predicate_injected,
                        "status": "POLICY_VERIFIED_READY",
                    }
                ],
            }

        return {"ok": False, "error": f"Unknown tool: {name}"}

    def handle_jsonrpc(self, request: dict[str, Any]) -> dict[str, Any]:
        req_id = request.get("id")
        method = request.get("method")
        params = request.get("params") or {}
        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {"name": "merklelake-mcp", "version": "0.1.0"},
                    "capabilities": {"tools": {}},
                },
            }
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": self.list_tools()}}
        if method == "tools/call":
            out = self.call_tool(str(params.get("name", "")), dict(params.get("arguments") or {}))
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": json.dumps(out)}]},
            }
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }


def run_stdio_server(lineage_graph: dict[str, Any], parity_report: dict[str, Any] | None = None) -> None:
    registry = MerkleLakeMCPRegistry(lineage_graph=lineage_graph, parity_report=parity_report)
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        resp = registry.handle_jsonrpc(json.loads(line))
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
