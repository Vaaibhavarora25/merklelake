from pathlib import Path

from merklelake.dataset import generate_lakehouse_dataset
from merklelake.parity import (
    detect_pii_in_free_text,
    reconcile_parquet_tables,
    verify_cdc_idempotency,
)


def test_merkle_parity_catches_all_injected_faults(tmp_path: Path) -> None:
    manifest = generate_lakehouse_dataset(tmp_path, rows=20_000, seed=42, inject_faults=True)
    assert manifest.timezone_drift_rows > 0
    assert manifest.float_precision_drift_rows > 0
    assert manifest.late_cdc_duplicate_rows > 0
    assert manifest.pii_leak_rows > 0

    clean = reconcile_parquet_tables(
        tmp_path / "trips_source.parquet", tmp_path / "trips_source.parquet"
    )
    assert clean.verdict == "PASS"
    assert clean.drilldown_savings_pct == 100.0

    faulty = reconcile_parquet_tables(
        tmp_path / "trips_source.parquet", tmp_path / "trips_target_faulty.parquet"
    )
    assert faulty.verdict == "FAIL_DRIFT_DETECTED"
    assert faulty.partitions_mismatched > 0
    assert abs(faulty.global_dollar_delta) > 0.0

    cdc = verify_cdc_idempotency(tmp_path / "payments_cdc.parquet")
    assert cdc["idempotent_pass"] is True
    assert cdc["duplicates_remaining_after_merge"] == 0

    pii = detect_pii_in_free_text(tmp_path / "dispatch_notes.parquet")
    assert pii["recall_pct"] == 100.0
    assert pii["false_negatives"] == 0
