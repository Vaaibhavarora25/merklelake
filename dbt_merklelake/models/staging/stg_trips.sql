SELECT
    trip_id,
    tenant_id,
    vendor_id,
    pickup_ts_utc,
    pickup_date,
    pu_zone_id,
    passenger_count,
    CAST(fare_amount_cents AS DECIMAL(18, 2)) / 100.0 AS fare_amount,
    CAST(tip_amount AS DECIMAL(18, 2)) AS tip_amount,
    payment_type
FROM read_parquet('{{ var("data_dir") }}/trips_source.parquet')
WHERE trip_id IS NOT NULL
  AND fare_amount_cents >= 0
