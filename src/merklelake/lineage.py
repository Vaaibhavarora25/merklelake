"""AST-driven column-level lineage & PII tag propagation via sqlglot."""

from __future__ import annotations

import re
from collections import deque
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import exp

DEFAULT_PII_SOURCES: dict[str, str] = {
    "bronze.trips_source.customer_email": "PII_EMAIL",
    "bronze.trips_source.driver_phone": "PII_PHONE",
    "bronze.dispatch_notes.raw_note": "PII_FREE_TEXT",
}


@dataclass(frozen=True)
class LineageEdge:
    source_node: str
    target_node: str
    transformation: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


def _strip_jinja_and_sqlx(sql_text: str) -> tuple[str, dict[str, str]]:
    """Replace dbt `ref()`/`source()`/`config()` and Dataform `config {}`/`ref()` for clean sqlglot parsing."""
    alias_map: dict[str, str] = {}
    cleaned = sql_text
    # Remove dbt config(...) blocks
    cleaned = re.sub(r"\{\{\s*config\s*\([\s\S]*?\)\s*\}\}", "", cleaned)
    # Remove Dataform config { ... } blocks
    cleaned = re.sub(r"config\s*\{[\s\S]*?\}", "", cleaned, count=1)

    def _repl_source(m: re.Match[str]) -> str:
        tbl = f"{m.group(1)}.{m.group(2)}"
        safe = f"{m.group(1)}__{m.group(2)}"
        alias_map[safe] = tbl
        return safe

    def _repl_ref(m: re.Match[str]) -> str:
        name = m.group(1)
        safe = name
        alias_map[safe] = name
        return safe

    cleaned = re.sub(r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", _repl_source, cleaned)
    cleaned = re.sub(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", _repl_ref, cleaned)
    cleaned = re.sub(r"\$\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}", _repl_ref, cleaned)
    # Remove residual jinja comments/expressions like {% ... %}
    cleaned = re.sub(r"\{%[\s\S]*?%\}", "", cleaned)
    return cleaned.strip(), alias_map


def extract_model_lineage(
    target_model: str,
    sql_text: str,
    dialect: str = "bigquery",
) -> list[LineageEdge]:
    """Parse a SQL model with sqlglot AST and emit column-level source -> target edges."""
    cleaned, alias_map = _strip_jinja_and_sqlx(sql_text)
    if not cleaned:
        return []
    parsed = sqlglot.parse_one(cleaned, read=dialect)
    edges: list[LineageEdge] = []

    # Map table alias -> canonical table name
    tables: dict[str, str] = {}
    first_table = ""
    for tbl in parsed.find_all(exp.Table):
        raw_name = tbl.name
        canonical = alias_map.get(raw_name, f"{tbl.db}.{raw_name}" if tbl.db else raw_name)
        if not first_table:
            first_table = canonical
        if tbl.alias:
            tables[tbl.alias] = canonical
        tables[raw_name] = canonical

    select_expr = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if select_expr is None:
        return edges

    for proj in select_expr.expressions:
        out_col = proj.alias_or_name
        if not out_col or out_col == "*":
            continue
        target_node = f"{target_model}.{out_col}"
        cols = list(proj.find_all(exp.Column))
        transform = proj.sql(dialect=dialect)[:120]
        if not cols:
            continue
        seen_src: set[str] = set()
        for col in cols:
            src_tbl = tables.get(col.table, first_table) if col.table else first_table
            if not src_tbl:
                continue
            src_node = f"{src_tbl}.{col.name}"
            if src_node in seen_src:
                continue
            seen_src.add(src_node)
            edges.append(
                LineageEdge(
                    source_node=src_node,
                    target_node=target_node,
                    transformation=transform,
                )
            )
    return edges


def build_lineage_graph(
    sql_models: list[tuple[str, str, str]],
    pii_sources: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Build complete column-level lineage DAG and propagate PII tags downstream."""
    pii_map = dict(pii_sources or DEFAULT_PII_SOURCES)
    edges: list[LineageEdge] = []
    node_set: set[str] = set(pii_map.keys())

    for model_name, sql_text, dialect in sql_models:
        model_edges = extract_model_lineage(model_name, sql_text, dialect=dialect)
        for e in model_edges:
            edges.append(e)
            node_set.add(e.source_node)
            node_set.add(e.target_node)

    # Adjacency list for BFS PII propagation
    adj: dict[str, list[str]] = {}
    for e in edges:
        adj.setdefault(e.source_node, []).append(e.target_node)

    propagated_pii: dict[str, set[str]] = {k: {v} for k, v in pii_map.items()}
    queue: deque[str] = deque(pii_map.keys())
    while queue:
        cur = queue.popleft()
        for nxt in adj.get(cur, []):
            cur_tags = propagated_pii.get(cur, set())
            nxt_tags = propagated_pii.setdefault(nxt, set())
            before = len(nxt_tags)
            nxt_tags.update(cur_tags)
            if len(nxt_tags) > before:
                queue.append(nxt)

    nodes = []
    for node_id in sorted(node_set):
        parts = node_id.rsplit(".", 1)
        table = parts[0] if len(parts) == 2 else "unknown"
        col = parts[1] if len(parts) == 2 else node_id
        layer = (
            "bronze"
            if table.startswith("bronze.")
            else "silver"
            if ("stg_" in table or "silver_" in table)
            else "gold"
        )
        tags = sorted(propagated_pii.get(node_id, set()))
        nodes.append(
            {
                "id": node_id,
                "table": table,
                "column": col,
                "layer": layer,
                "pii_tags": tags,
                "is_pii": len(tags) > 0,
            }
        )

    return {
        "total_nodes": len(nodes),
        "total_edges": len(edges),
        "pii_source_count": len(pii_map),
        "pii_exposed_nodes": sum(1 for n in nodes if n["is_pii"]),
        "nodes": nodes,
        "edges": [e.to_dict() for e in edges],
    }


def compute_blast_radius(graph: dict[str, Any], column_id: str) -> dict[str, Any]:
    """Return every downstream column impacted by changing or leaking `column_id`."""
    adj: dict[str, list[str]] = {}
    for e in graph.get("edges", []):
        adj.setdefault(e["source_node"], []).append(e["target_node"])

    visited: set[str] = set()
    queue: deque[str] = deque([column_id])
    while queue:
        cur = queue.popleft()
        for nxt in adj.get(cur, []):
            if nxt not in visited:
                visited.add(nxt)
                queue.append(nxt)

    pii_lookup = {n["id"]: n["pii_tags"] for n in graph.get("nodes", [])}
    return {
        "origin": column_id,
        "origin_pii_tags": pii_lookup.get(column_id, []),
        "downstream_count": len(visited),
        "downstream_columns": sorted(visited),
    }


def collect_project_lineage(repo_root: str | Path) -> dict[str, Any]:
    """Load real dbt models from the repository and build column-level lineage DAG."""
    root = Path(repo_root)
    models: list[tuple[str, str, str]] = []
    for sql_file in sorted((root / "dbt_merklelake" / "models").rglob("*.sql")):
        models.append((sql_file.stem, sql_file.read_text(encoding="utf-8"), "duckdb"))
    # Include curated Silver/Gold aliases for schema-level PII exposure tracking
    models.append(
        (
            "dispatch_notes_silver",
            "SELECT note_id, trip_id, tenant_id, raw_note AS sanitized_note FROM {{ source('bronze', 'dispatch_notes') }}",
            "bigquery",
        )
    )
    return build_lineage_graph(models)
