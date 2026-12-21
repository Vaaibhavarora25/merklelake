"""Governed Google ADK + MCP data-ops agent with hybrid lexical RAG over runbooks & lineage."""

from __future__ import annotations

import math
import re
from collections import Counter
from dataclasses import asdict, dataclass
from typing import Any

from merklelake.mcp_server import MerkleLakeMCPRegistry

RUNBOOK_DOCS: list[dict[str, str]] = [
    {
        "id": "rb-tz-drift",
        "title": "Timezone DST Drift Runbook",
        "text": (
            "UTC vs America/New_York DST transition shifts pickup_ts_utc across midnight UTC, "
            "causing pickup_date partition mismatches. Fix: convert explicitly with AT TIME ZONE 'UTC' "
            "and standardize Gold partitions on UTC date."
        ),
    },
    {
        "id": "rb-float-drift",
        "title": "Spark DOUBLE vs BigQuery NUMERIC Precision Runbook",
        "text": (
            "Binary DOUBLE/FLOAT rounding diverges from BigQuery NUMERIC(18,2) during SUM aggregations. "
            "Fix: migrate financial columns to integer cents or CAST(... AS NUMERIC)."
        ),
    },
    {
        "id": "rb-cdc-dedup",
        "title": "Late-Arriving CDC Duplicate Upsert Runbook",
        "text": (
            "Out-of-order CDC replay events inflate GMV when ingested via append-only jobs. "
            "Fix: apply QUALIFY ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY event_ts DESC, cdc_op ASC) = 1 "
            "and route conflicting schema rows to quarantine_cdc."
        ),
    },
    {
        "id": "rb-pii-mask",
        "title": "PII Governance & Free-Text Masking Runbook",
        "text": (
            "Customer emails, driver phones, and free-text dispatch_notes carry PII_EMAIL, PII_PHONE, and "
            "PII_FREE_TEXT tags compiled from Unity Catalog into Dataplex Policy Tags. Non-DPO roles must query "
            "masked views or aggregate metrics only."
        ),
    },
    {
        "id": "rb-cost-guard",
        "title": "BigQuery Scan Cost-Guard Runbook",
        "text": (
            "Unpartitioned full-table scans on trips_source_unpartitioned or raw_events_archive exceed "
            "per-role maximum_bytes_billed limits. Always include a pickup_date partition filter."
        ),
    },
    {
        "id": "rb-schema-drift",
        "title": "Breaking Schema Evolution Contract Runbook",
        "text": (
            "Upstream type widening from DECIMAL(18,2) to DOUBLE triggers QUARANTINE_AND_CAST_NUMERIC. "
            "Trace downstream column lineage before approving dbt/Dataform model promotion."
        ),
    },
]


def _tokenize(text: str) -> list[str]:
    return re.findall(r"[a-z0-9_]+", text.lower())


def retrieve_runbooks_bm25(query: str, top_k: int = 2) -> list[dict[str, Any]]:
    """Lightweight deterministic BM25 retrieval over migration runbooks (zero external API)."""
    q_tokens = _tokenize(query)
    if not q_tokens:
        return []
    docs_tokens = [_tokenize(d["title"] + " " + d["text"]) for d in RUNBOOK_DOCS]
    n_docs = len(docs_tokens)
    avgdl = sum(len(dt) for dt in docs_tokens) / max(n_docs, 1)
    k1, b = 1.5, 0.75

    df: Counter[str] = Counter()
    for dt in docs_tokens:
        for tok in set(dt):
            df[tok] += 1

    scored: list[dict[str, Any]] = []
    for doc, dt in zip(RUNBOOK_DOCS, docs_tokens, strict=True):
        tf = Counter(dt)
        score = 0.0
        for q in q_tokens:
            if q not in tf:
                continue
            idf = math.log((n_docs - df[q] + 0.5) / (df[q] + 0.5) + 1.0)
            denom = tf[q] + k1 * (1.0 - b + b * len(dt) / avgdl)
            score += idf * (tf[q] * (k1 + 1.0)) / denom
        if score > 0:
            scored.append({"id": doc["id"], "title": doc["title"], "text": doc["text"], "score": round(score, 3)})
    scored.sort(key=lambda x: float(x["score"]), reverse=True)
    return scored[:top_k]


@dataclass(frozen=True)
class AgentResponse:
    prompt: str
    mode: str  # google_adk_live | deterministic_replay
    tool_calls: list[dict[str, Any]]
    citations: list[str]
    blocked_by_policy: bool
    policy_rule: str
    answer: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class GovernedDataOpsAgent:
    """Google ADK-compatible agent strictly wrapping all data access behind MCP + AST firewall."""

    def __init__(self, registry: MerkleLakeMCPRegistry, enable_live_adk: bool = False) -> None:
        self.registry = registry
        self.adk_available = False
        if enable_live_adk:
            try:
                import google.adk  # noqa: F401
                self.adk_available = True
            except Exception:
                self.adk_available = False

    def ask(
        self,
        prompt: str,
        sql_candidate: str | None = None,
        column_id: str | None = None,
        caller_role: str = "finance_analyst",
        tenant_id: str = "tenant_nyc",
    ) -> AgentResponse:
        tool_calls: list[dict[str, Any]] = []
        citations: list[str] = []
        mode = "google_adk_live" if self.adk_available else "deterministic_replay"

        # Step 1: Retrieve relevant migration runbooks via BM25 RAG
        hits = retrieve_runbooks_bm25(prompt, top_k=2)
        for h in hits:
            citations.append(h["id"])

        # Step 2: Enforce below-the-LLM AST firewall on any SQL query
        if sql_candidate is not None:
            mcp_out = self.registry.call_tool(
                "query_governed_gold",
                {"sql": sql_candidate, "caller_role": caller_role, "tenant_id": tenant_id},
            )
            tool_calls.append({"tool": "query_governed_gold", "input": {"sql": sql_candidate, "role": caller_role, "tenant_id": tenant_id}, "output": mcp_out})
            decision = mcp_out.get("policy_decision", {})
            if not mcp_out.get("ok"):
                return AgentResponse(
                    prompt=prompt,
                    mode=mode,
                    tool_calls=tool_calls,
                    citations=citations,
                    blocked_by_policy=True,
                    policy_rule=decision.get("rule_triggered", "DENIED"),
                    answer=f"BLOCKED [{decision.get('rule_triggered')}]: {decision.get('reason')}",
                )
            return AgentResponse(
                prompt=prompt,
                mode=mode,
                tool_calls=tool_calls,
                citations=citations,
                blocked_by_policy=False,
                policy_rule="ALLOW",
                answer=(
                    f"ALLOWED (RLS={decision.get('rls_predicate_injected')}; "
                    f"est={decision.get('estimated_bytes', 0) / 1e6:.1f} MB). "
                    f"Rewritten SQL: {decision.get('rewritten_sql')}"
                ),
            )

        # Step 3: Column lineage / PII blast radius tool call
        if column_id is not None:
            mcp_out = self.registry.call_tool("check_pii_blast_radius", {"column_id": column_id})
            tool_calls.append({"tool": "check_pii_blast_radius", "input": {"column_id": column_id}, "output": mcp_out})
            res = mcp_out["result"]
            return AgentResponse(
                prompt=prompt,
                mode=mode,
                tool_calls=tool_calls,
                citations=citations,
                blocked_by_policy=False,
                policy_rule="ALLOW",
                answer=(
                    f"Column {column_id} (PII tags: {res['origin_pii_tags']}) impacts "
                    f"{res['downstream_count']} downstream columns: {res['downstream_columns']}."
                ),
            )

        # Step 4: Drift diagnosis & runbook citation
        if any(k in prompt.lower() for k in ("drift", "merkle", "parity", "delta", "mismatch")):
            drift = self.registry.call_tool(
                "inspect_merkle_drift",
                {"source_parquet": "", "target_parquet": ""},
            )
            tool_calls.append({"tool": "inspect_merkle_drift", "input": {}, "output": {"verdict": drift.get("result", {}).get("verdict")}})
            verdict = drift.get("result", {}).get("verdict", "UNKNOWN")
            top_tip = hits[0]["text"] if hits else "Review partition Merkle digests."
            return AgentResponse(
                prompt=prompt,
                mode=mode,
                tool_calls=tool_calls,
                citations=citations,
                blocked_by_policy=False,
                policy_rule="ALLOW",
                answer=f"Parity verdict={verdict}. Guidance: {top_tip}",
            )

        top_tip = hits[0]["text"] if hits else "No matching runbook found."
        return AgentResponse(
            prompt=prompt,
            mode=mode,
            tool_calls=tool_calls,
            citations=citations,
            blocked_by_policy=False,
            policy_rule="ALLOW",
            answer=top_tip,
        )
