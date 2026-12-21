from merklelake.transpiler import MIGRATION_CORPUS, run_migration_corpus, transpile_query


def test_all_12_corpus_queries_transpile_to_valid_bigquery() -> None:
    assert len(MIGRATION_CORPUS) == 12
    summary = run_migration_corpus()
    assert summary["ast_valid_count"] == 12
    assert summary["ast_valid_pct"] == 100.0
    assert summary["hazards_flagged"] >= 4


def test_float_and_timezone_hazards_flagged() -> None:
    sf05 = next(c for c in MIGRATION_CORPUS if c.case_id == "SF-05")
    sp01 = next(c for c in MIGRATION_CORPUS if c.case_id == "SP-01")
    r_tz = transpile_query(sf05)
    r_fl = transpile_query(sp01)
    assert any("TIMEZONE" in h for h in r_tz.hazards)
    assert any("FLOAT_PRECISION" in h for h in r_fl.hazards)
