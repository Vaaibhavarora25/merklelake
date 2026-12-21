"""Deterministic NYC-Taxi-schema lakehouse dataset generator with 5 real migration faults.

Generates reproducible Parquet tables (zero real PII):
  - trips_source.parquet: clean canonical trips
  - trips_target_faulty.parquet (when inject_faults=True): timezone & float precision drift
  - payments_cdc.parquet: payment CDC events (with optional late out-of-order duplicates)
  - dispatch_notes.parquet: free-text notes (with optional synthetic email/phone PII leaks)
  - schema_event_v2.json: upstream schema evolution contract event
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

TENANTS = ("tenant_nyc", "tenant_chi", "tenant_sf")
ZONES = (101, 132, 161, 162, 186, 230, 236, 237, 238, 261)
PAYMENT_TYPES = ("CARD", "CASH", "UPI_WALLET", "CORPORATE")


@dataclass(frozen=True)
class FaultManifest:
    seed: int
    total_trips: int
    total_cdc_events: int
    total_notes: int
    faults_injected: bool
    timezone_drift_rows: int
    float_precision_drift_rows: int
    float_drift_dollar_delta: float
    late_cdc_duplicate_rows: int
    schema_evolution_field: str | None
    pii_leak_rows: int
    files: dict[str, str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _synthetic_email(rng: random.Random, idx: int) -> str:
    domains = ("example.invalid", "demo-corp.test", "synth-mail.local")
    return f"rider.{idx}.{rng.randint(100, 999)}@{rng.choice(domains)}"


def _synthetic_phone(rng: random.Random) -> str:
    if rng.random() < 0.5:
        return f"+1-555-{rng.randint(200, 999)}-{rng.randint(1000, 9999)}"
    return f"+91-90000-{rng.randint(10000, 99999)}"


def generate_lakehouse_dataset(
    out_dir: str | Path,
    rows: int = 500_000,
    seed: int = 42,
    inject_faults: bool = True,
) -> FaultManifest:
    """Generate reproducible NYC-Taxi-schema Parquet files + optional 5 planted migration faults."""
    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)

    # Start around US DST transition window (Nov 2026) so UTC vs America/New_York shift is authentic
    base_ts = datetime(2026, 10, 29, 0, 0, 0, tzinfo=UTC)
    num_days = 10

    trip_ids: list[str] = []
    tenant_ids: list[str] = []
    pickup_utc: list[datetime] = []
    pickup_target: list[datetime] = []
    pickup_dates_src: list[str] = []
    pickup_dates_tgt: list[str] = []
    pu_zones: list[int] = []
    passenger_counts: list[int] = []
    fare_src_cents: list[int] = []
    fare_tgt_float: list[float] = []
    tip_src_cents: list[int] = []
    payment_types: list[str] = []
    vendor_ids: list[int] = []
    customer_emails: list[str] = []
    driver_phones: list[str] = []

    tz_drift_rows = 0
    float_drift_rows = 0
    float_delta_sum = 0.0

    # Generate in pure Python lists (500k rows takes ~1.5-2.5s)
    for i in range(rows):
        tid = f"TRIP-{i:07d}"
        tenant = TENANTS[i % len(TENANTS)]
        day_offset = i % num_days
        # Cluster some rides near midnight UTC to expose real UTC vs America/New_York bucket drift
        if i % 11 == 0:
            sec_in_day = rng.randint(0, 4 * 3600 - 1)
        else:
            sec_in_day = rng.randint(0, 86_399)
        ts = base_ts + timedelta(days=day_offset, seconds=sec_in_day)
        src_date = ts.strftime("%Y-%m-%d")

        # Skewed vendor/zone distribution for realistic Spark skew benchmark
        vendor = 1 if rng.random() < 0.78 else 2
        zone = ZONES[0] if rng.random() < 0.45 else ZONES[rng.randint(1, len(ZONES) - 1)]
        pax = 1 if rng.random() < 0.72 else rng.randint(2, 5)
        # Base fare in exact integer cents
        cents = rng.randint(850, 7450)
        tip_cents = int(round(cents * rng.choice((0.0, 0.10, 0.15, 0.18, 0.20))))
        pay_type = PAYMENT_TYPES[i % len(PAYMENT_TYPES)]

        # Fault 1: UTC vs America/New_York (EDT -4h before Nov 1 06:00Z, EST -5h after)
        dst_switch = datetime(2026, 11, 1, 6, 0, 0, tzinfo=UTC)
        ny_offset = timedelta(hours=-4 if ts < dst_switch else -5)
        ts_tgt = ts
        tgt_date = src_date
        if inject_faults and (i % 37 == 0):
            ts_tgt = ts + ny_offset
            tgt_date = ts_tgt.strftime("%Y-%m-%d")
            if tgt_date != src_date:
                tz_drift_rows += 1

        # Fault 2: Spark binary FLOAT truncation vs exact NUMERIC(18,2)
        src_dollars = cents / 100.0
        tgt_dollars = src_dollars
        if inject_faults and (i % 29 == 0):
            # Emulate naive FLOAT rounding/truncation drift (exact reproducible cent skew)
            noisy = math.floor((src_dollars + 0.0049) * 10.0) / 10.0
            if abs(noisy - src_dollars) >= 0.01:
                tgt_dollars = round(noisy, 2)
                float_drift_rows += 1
                float_delta_sum += tgt_dollars - src_dollars

        trip_ids.append(tid)
        tenant_ids.append(tenant)
        pickup_utc.append(ts)
        pickup_target.append(ts_tgt)
        pickup_dates_src.append(src_date)
        pickup_dates_tgt.append(tgt_date)
        pu_zones.append(zone)
        passenger_counts.append(pax)
        fare_src_cents.append(cents)
        fare_tgt_float.append(tgt_dollars)
        tip_src_cents.append(tip_cents)
        payment_types.append(pay_type)
        vendor_ids.append(vendor)
        customer_emails.append(_synthetic_email(rng, i))
        driver_phones.append(_synthetic_phone(rng))

    src_table = pa.table(
        {
            "trip_id": pa.array(trip_ids, type=pa.string()),
            "tenant_id": pa.array(tenant_ids, type=pa.string()),
            "vendor_id": pa.array(vendor_ids, type=pa.int32()),
            "pickup_ts_utc": pa.array(pickup_utc, type=pa.timestamp("us", tz="UTC")),
            "pickup_date": pa.array(pickup_dates_src, type=pa.string()),
            "pu_zone_id": pa.array(pu_zones, type=pa.int32()),
            "passenger_count": pa.array(passenger_counts, type=pa.int32()),
            "fare_amount_cents": pa.array(fare_src_cents, type=pa.int64()),
            "fare_amount": pa.array([c / 100.0 for c in fare_src_cents], type=pa.float64()),
            "tip_amount": pa.array([c / 100.0 for c in tip_src_cents], type=pa.float64()),
            "payment_type": pa.array(payment_types, type=pa.string()),
            "customer_email": pa.array(customer_emails, type=pa.string()),
            "driver_phone": pa.array(driver_phones, type=pa.string()),
        }
    )
    src_path = target_dir / "trips_source.parquet"
    pq.write_table(src_table, src_path, compression="snappy")

    tgt_table = pa.table(
        {
            "trip_id": pa.array(trip_ids, type=pa.string()),
            "tenant_id": pa.array(tenant_ids, type=pa.string()),
            "vendor_id": pa.array(vendor_ids, type=pa.int32()),
            "pickup_ts_utc": pa.array(pickup_target, type=pa.timestamp("us", tz="UTC")),
            "pickup_date": pa.array(pickup_dates_tgt, type=pa.string()),
            "pu_zone_id": pa.array(pu_zones, type=pa.int32()),
            "passenger_count": pa.array(passenger_counts, type=pa.int32()),
            "fare_amount_cents": pa.array(
                [int(round(v * 100)) for v in fare_tgt_float], type=pa.int64()
            ),
            "fare_amount": pa.array(fare_tgt_float, type=pa.float64()),
            "tip_amount": pa.array([c / 100.0 for c in tip_src_cents], type=pa.float64()),
            "payment_type": pa.array(payment_types, type=pa.string()),
            "customer_email": pa.array(customer_emails, type=pa.string()),
            "driver_phone": pa.array(driver_phones, type=pa.string()),
        }
    )
    tgt_path = target_dir / "trips_target_faulty.parquet"
    pq.write_table(tgt_table, tgt_path, compression="snappy")

    # Fault 3: payments_cdc.parquet with ~1.8% late-arriving duplicate CDC upserts
    cdc_trip_ids: list[str] = []
    cdc_payment_ids: list[str] = []
    cdc_tenants: list[str] = []
    cdc_amounts: list[float] = []
    cdc_event_ts: list[datetime] = []
    cdc_op: list[str] = []
    cdc_is_late_dupe: list[bool] = []
    cdc_limit = min(rows, max(5_000, rows // 2))
    late_dupes = 0

    for i in range(cdc_limit):
        pid = f"PAY-{i:07d}"
        amt = round((fare_src_cents[i] + tip_src_cents[i]) / 100.0, 2)
        ev_ts = pickup_utc[i] + timedelta(seconds=rng.randint(120, 900))
        cdc_payment_ids.append(pid)
        cdc_trip_ids.append(trip_ids[i])
        cdc_tenants.append(tenant_ids[i])
        cdc_amounts.append(amt)
        cdc_event_ts.append(ev_ts)
        cdc_op.append("INSERT")
        cdc_is_late_dupe.append(False)

        if inject_faults and (i % 55 == 0):
            # Out-of-order late replay (older or identical event_ts)
            late_dupes += 1
            cdc_payment_ids.append(pid)
            cdc_trip_ids.append(trip_ids[i])
            cdc_tenants.append(tenant_ids[i])
            cdc_amounts.append(amt)
            cdc_event_ts.append(ev_ts - timedelta(seconds=rng.randint(10, 60)))
            cdc_op.append("UPSERT_REPLAY")
            cdc_is_late_dupe.append(True)

    cdc_path = target_dir / "payments_cdc.parquet"
    pq.write_table(
        pa.table(
            {
                "payment_id": pa.array(cdc_payment_ids, type=pa.string()),
                "trip_id": pa.array(cdc_trip_ids, type=pa.string()),
                "tenant_id": pa.array(cdc_tenants, type=pa.string()),
                "gross_amount": pa.array(cdc_amounts, type=pa.float64()),
                "event_ts": pa.array(cdc_event_ts, type=pa.timestamp("us", tz="UTC")),
                "cdc_op": pa.array(cdc_op, type=pa.string()),
                "is_late_replay": pa.array(cdc_is_late_dupe, type=pa.bool_()),
            }
        ),
        cdc_path,
        compression="snappy",
    )

    # Fault 5: dispatch_notes.parquet with synthetic free-text email/phone PII leaks
    note_count = min(20_000, max(500, rows // 25))
    note_ids: list[str] = []
    note_trips: list[str] = []
    note_tenants: list[str] = []
    note_texts: list[str] = []
    note_has_pii: list[bool] = []
    pii_leaks = 0
    templates_clean = (
        "Standard airport curb pickup completed.",
        "Meter verified; tolls included in base fare.",
        "Rider requested quiet ride; no issues.",
        "Traffic reroute near midtown tunnel.",
    )
    for i in range(note_count):
        note_ids.append(f"NOTE-{i:06d}")
        note_trips.append(trip_ids[i])
        note_tenants.append(tenant_ids[i])
        if inject_faults and (i % 19 == 0):
            pii_leaks += 1
            note_texts.append(
                f"Receipt forwarded to {_synthetic_email(rng, i)}; call {_synthetic_phone(rng)}"
            )
            note_has_pii.append(True)
        else:
            note_texts.append(rng.choice(templates_clean))
            note_has_pii.append(False)

    notes_path = target_dir / "dispatch_notes.parquet"
    pq.write_table(
        pa.table(
            {
                "note_id": pa.array(note_ids, type=pa.string()),
                "trip_id": pa.array(note_trips, type=pa.string()),
                "tenant_id": pa.array(note_tenants, type=pa.string()),
                "raw_note": pa.array(note_texts, type=pa.string()),
                "contains_synthetic_pii": pa.array(note_has_pii, type=pa.bool_()),
            }
        ),
        notes_path,
        compression="snappy",
    )

    # Fault 4: breaking schema evolution contract event
    schema_event_path = target_dir / "schema_event_v2.json"
    schema_event = {
        "schema_version": "v2" if inject_faults else "v1",
        "source_table": "bronze.trips_source",
        "expected_columns": {
            "trip_id": "STRING",
            "tenant_id": "STRING",
            "pickup_date": "STRING",
            "fare_amount": "DECIMAL(18,2)",
            "tip_amount": "DECIMAL(18,2)",
        },
        "observed_columns": {
            "trip_id": "STRING",
            "tenant_id": "STRING",
            "pickup_date": "STRING",
            "fare_amount": "DOUBLE" if inject_faults else "DECIMAL(18,2)",
            "fare_base_usd": "DECIMAL(18,2)" if inject_faults else None,
            "tip_amount": "DECIMAL(18,2)",
        },
        "breaking_changes": (
            [
                {
                    "column": "fare_amount",
                    "change": "TYPE_WIDEN_FLOAT_PRECISION_RISK",
                    "from": "DECIMAL(18,2)",
                    "to": "DOUBLE",
                    "recommended_action": "QUARANTINE_AND_CAST_NUMERIC",
                },
                {
                    "column": "fare_base_usd",
                    "change": "UNDECLARED_NEW_COLUMN",
                    "recommended_action": "ALLOW_FIELD_ADDITION_WITH_LINEAGE_CHECK",
                },
            ]
            if inject_faults
            else []
        ),
    }
    schema_event_path.write_text(json.dumps(schema_event, indent=2), encoding="utf-8")

    manifest = FaultManifest(
        seed=seed,
        total_trips=rows,
        total_cdc_events=len(cdc_payment_ids),
        total_notes=note_count,
        faults_injected=inject_faults,
        timezone_drift_rows=tz_drift_rows,
        float_precision_drift_rows=float_drift_rows,
        float_drift_dollar_delta=round(float_delta_sum, 2),
        late_cdc_duplicate_rows=late_dupes,
        schema_evolution_field="fare_amount" if inject_faults else None,
        pii_leak_rows=pii_leaks,
        files={
            "trips_source": str(src_path),
            "trips_target_faulty": str(tgt_path),
            "payments_cdc": str(cdc_path),
            "dispatch_notes": str(notes_path),
            "schema_event": str(schema_event_path),
        },
    )
    (target_dir / "manifest.json").write_text(
        json.dumps(manifest.to_dict(), indent=2), encoding="utf-8"
    )
    return manifest
