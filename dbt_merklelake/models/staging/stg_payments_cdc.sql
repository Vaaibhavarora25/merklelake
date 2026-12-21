WITH ranked AS (
    SELECT
        payment_id,
        trip_id,
        tenant_id,
        CAST(gross_amount AS DECIMAL(18, 2)) AS gross_amount,
        event_ts,
        cdc_op,
        ROW_NUMBER() OVER (
            PARTITION BY payment_id
            ORDER BY event_ts DESC, cdc_op ASC
        ) AS rn
    FROM read_parquet('{{ var("data_dir") }}/payments_cdc.parquet')
)
SELECT
    payment_id,
    trip_id,
    tenant_id,
    gross_amount,
    event_ts,
    cdc_op
FROM ranked
WHERE rn = 1
