SELECT
    t.pickup_date,
    t.tenant_id,
    COUNT(t.trip_id) AS trip_count,
    ROUND(SUM(t.fare_amount), 2) AS gross_revenue,
    ROUND(SUM(t.tip_amount), 2) AS total_tips,
    COUNT(p.payment_id) AS matched_payments
FROM {{ ref('stg_trips') }} AS t
LEFT JOIN {{ ref('stg_payments_cdc') }} AS p
    ON t.trip_id = p.trip_id
GROUP BY t.pickup_date, t.tenant_id
ORDER BY t.pickup_date, t.tenant_id
