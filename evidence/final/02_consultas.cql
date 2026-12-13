-- q1_costos_rango
SELECT usage_date, service, daily_cost_usd, requests FROM cloud_analytics.org_daily_usage_by_service WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-18' AND usage_date <= '2025-08-31';

-- q2_top_servicios_14d
SELECT cost_rank, service, cost_window_usd, window_complete FROM cloud_analytics.top_services_by_org_14d WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31' LIMIT 3;

-- q3_tickets_criticos_30d
SELECT date, tickets, sla_breached, sla_breach_rate, csat_avg FROM cloud_analytics.tickets_daily_by_severity WHERE severity = 'critical' AND date >= '2025-08-02' AND date <= '2025-08-31';

-- q4_revenue_mensual
SELECT month, currency, fx_rate, subtotal_usd, credits_usd, taxes_usd, revenue_usd, total_facturado_usd FROM cloud_analytics.revenue_by_org_month WHERE org_id = 'org_53lc58dr';

-- q5_genai_diario
SELECT date, genai_tokens, genai_cost_usd, cost_per_1k_tokens FROM cloud_analytics.genai_tokens_by_org_date WHERE org_id = 'org_pbhsahxt' AND date >= '2025-08-18' AND date <= '2025-08-31';

