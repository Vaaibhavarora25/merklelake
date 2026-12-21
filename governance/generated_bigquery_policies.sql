-- Compiled automatically by merklelake from databricks_unity_catalog
-- Target: gcp_dataplex_knowledge_catalog (US)

CREATE OR REPLACE ROW ACCESS POLICY tenant_isolation_policy
ON `merklelake_gold.fct_daily_revenue`
GRANT TO ('group:finance_analyst@example.com', 'group:data_engineer@example.com')
FILTER USING (tenant_id = SESSION_USER());

CREATE OR REPLACE ROW ACCESS POLICY tenant_isolation_stg_trips
ON `merklelake_gold.stg_trips`
GRANT TO ('group:finance_analyst@example.com', 'group:data_engineer@example.com')
FILTER USING (tenant_id = SESSION_USER());

CREATE OR REPLACE ROW ACCESS POLICY tenant_isolation_dispatch
ON `merklelake_gold.dispatch_notes`
GRANT TO ('group:finance_analyst@example.com', 'group:data_engineer@example.com')
FILTER USING (tenant_id = SESSION_USER());

-- Column PII Policy Tag: customer_email -> merklelake_pii_taxonomy.PII_EMAIL (SHA256)
-- Column PII Policy Tag: driver_phone -> merklelake_pii_taxonomy.PII_PHONE (DEFAULT_MASKING_VALUE)
-- Column PII Policy Tag: dispatch_notes -> merklelake_pii_taxonomy.PII_FREE_TEXT (ALWAYS_NULL)
-- Column PII Policy Tag: raw_note -> merklelake_pii_taxonomy.PII_FREE_TEXT (ALWAYS_NULL)
