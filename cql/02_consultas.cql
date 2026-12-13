-- Las cinco consultas de negocio. Parámetros de la ejecución de referencia (13/12/2026).
-- Cada consulta lee una sola partición, sin ALLOW FILTERING.

-- 1 · Costos y requests diarios por organización y servicio en un rango de fechas
SELECT usage_date, service, daily_cost_usd, requests FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-18' AND usage_date <= '2025-08-31';

-- 2 · Top-N servicios por costo acumulado en los últimos 14 días para una organización
SELECT cost_rank, service, cost_window_usd, window_complete FROM cloud_analytics.top_services_by_org_14d
WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31' LIMIT 3;

-- 3 · Tickets críticos y tasa de SLA breach por día en los últimos 30 días
SELECT date, tickets, sla_breached, sla_breach_rate, csat_avg FROM cloud_analytics.tickets_daily_by_severity
WHERE severity = 'critical' AND date >= '2025-08-02' AND date <= '2025-08-31';

-- 4 · Revenue mensual con créditos e impuestos aplicados, normalizado a USD
SELECT month, currency, fx_rate, subtotal_usd, credits_usd, taxes_usd, revenue_usd, total_facturado_usd
FROM cloud_analytics.revenue_by_org_month WHERE org_id = 'org_53lc58dr';

-- 5 · Tokens GenAI y costo estimado por día
SELECT date, genai_tokens, genai_cost_usd, cost_per_1k_tokens FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = 'org_pbhsahxt' AND date >= '2025-08-18' AND date <= '2025-08-31';

-- Detalle: anomalías de costo de una organización
SELECT date, service, daily_cost_usd, hist_median, z_robusto FROM cloud_analytics.cost_anomalies_by_org
WHERE org_id = 'org_53lc58dr' AND date >= '2025-08-01';
