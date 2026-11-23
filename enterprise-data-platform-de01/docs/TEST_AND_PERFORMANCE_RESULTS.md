# DE-01 Test & Performance Results

## Automated Verification (`python3 -m unittest discover -v tests`)
- **Total Tests Executed:** 7
- **Passed:** 7 / 7 (`OK` in `0.030s`)
- **Covered Scenarios:**
  1. `test_sample_generation_and_dq_pass` — Verified deterministic Olist dataset generation and clean DQ pass.
  2. `test_dq_gate_halts_on_bad_data` — Verified fail-fast pipeline halt on injected duplicate `order_id` and negative `price`.
  3. `test_api_payload_parsing` — Verified Open-Meteo daily forecast payload parsing.
  4. `test_debezium_cdc_event_parsing` — Verified Debezium `u` (update) and `d` (delete) CDC envelope extraction.
  5. `test_idempotent_upsert` — Verified `ON CONFLICT DO UPDATE` idempotency across repeated runs (30 rows persisted without duplication).
  6. `test_datahub_lineage_and_alert_payload` — Verified DataHub URN lineage JSON export (4 downstream datasets) and Slack/email SLA alert payload formatting.
  7. `test_yaml_and_json_configs_valid` — Verified syntax validity of `docker-compose.yml`, dbt configs, DataHub recipes, Debezium connector JSON, and Great Expectations suite JSON.

## Sample Pipeline Execution Metrics
- **Sample Dataset Generated:** 40 customers, 120 orders, 235 order items
- **DQ Gate Result:** `success=True`, `orders_checked=120`, `items_checked=235`, `failures=[]`
- **DataHub Lineage Export:** `datahub/lineage_snapshot.json` (4 downstream datasets mapped)
