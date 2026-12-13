-- Generado por el notebook 03 · keyspace cloud_analytics (se crea desde el portal de Astra)

CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (org_id text, usage_date date, service text, org_name text, plan_tier text, daily_cost_usd double, requests double, cpu_hours double, storage_gb_hours double, genai_tokens bigint, carbon_kg double, events int, run_id text, PRIMARY KEY ((org_id), usage_date, service)) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

CREATE TABLE IF NOT EXISTS cloud_analytics.top_services_by_org_14d (org_id text, as_of_date date, cost_rank int, service text, cost_window_usd double, window_complete boolean, run_id text, PRIMARY KEY ((org_id, as_of_date), cost_rank)) WITH CLUSTERING ORDER BY (cost_rank ASC);

CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_daily_by_severity (severity text, date date, tickets bigint, sla_breached bigint, open_tickets bigint, sla_breach_rate double, csat_avg double, run_id text, PRIMARY KEY ((severity), date)) WITH CLUSTERING ORDER BY (date DESC);

CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (org_id text, month date, org_name text, currency text, fx_rate double, fx_corregido boolean, subtotal_usd double, credits_usd double, taxes_usd double, revenue_usd double, total_facturado_usd double, run_id text, PRIMARY KEY ((org_id), month)) WITH CLUSTERING ORDER BY (month DESC);

CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_date (org_id text, date date, genai_tokens bigint, genai_cost_usd double, events bigint, tokens_disponibles boolean, cost_per_1k_tokens double, run_id text, PRIMARY KEY ((org_id), date)) WITH CLUSTERING ORDER BY (date DESC);

CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_by_org_date (org_id text, date date, severity text, tickets bigint, sla_breached bigint, open_tickets bigint, sla_breach_rate double, csat_avg double, run_id text, PRIMARY KEY ((org_id), date, severity)) WITH CLUSTERING ORDER BY (date DESC, severity ASC);

CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomalies_by_org (org_id text, date date, service text, daily_cost_usd double, hist_n int, hist_median double, hist_mad double, z_robusto double, estado text, is_anomaly boolean, run_id text, PRIMARY KEY ((org_id), date, service)) WITH CLUSTERING ORDER BY (date DESC, service ASC);
