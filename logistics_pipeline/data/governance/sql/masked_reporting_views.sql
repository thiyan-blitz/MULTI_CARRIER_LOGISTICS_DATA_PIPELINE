-- Reference SQL view definitions for BI / analyst roles (no direct PII columns)
CREATE OR REPLACE VIEW logistics_gov.vw_gold_daily_carrier_sla AS
SELECT
    promised_date,
    carrier_id,
    tier_name,
    shipment_count,
    delivered_count,
    breached_count,
    sla_compliance_pct,
    avg_delay_hours,
    total_penalty_inr,
    total_weight_kg
FROM logistics_gold.mart_daily_carrier_sla;
