# Backlog

**Cloud Provider Analytics · versión 13/12/2026 (cierre del MVP)**

## Obligatorio: estado al cierre

| # | Ítem | Estado | Evidencia |
|---|---|---|---|
| O1 | Mart `revenue_by_org_month` y tabla en Cassandra | Hecho | Consulta 4 |
| O2 | Tabla Cassandra para el top-N de 14 días | Hecho (tabla propia, D-21) | Consulta 2 |
| O3 | Ingesta de `support_tickets`, `tickets_by_org_date` y SLA breach rate | Hecho | Consulta 3 |
| O4 | Mart `genai_tokens_by_org_date` y tabla en Cassandra | Hecho | Consulta 5 |
| O5 | Tabla Cassandra para anomalías de costo | Hecho (`cost_anomalies_by_org`) | Sección 6 del notebook 03 |
| O6 | Pruebas de calidad y transformaciones | Hecho (17 pruebas) | `evidence/final/tests_report.csv` |
| O7 | Diccionario de datos | Hecho | `docs/documentacion_tecnica.md` |
| O8 | Presentación, video y guion de defensa | Hecho | `docs/` |

## Deseable: estado al cierre

| # | Ítem | Estado |
|---|---|---|
| D1 | Modularizar en `src/` | Parcial: transformaciones como funciones reutilizadas por pipeline, pruebas e idempotencia; falta extraerlas a módulos |
| D2 | Regla para la incoherencia servicio-métrica | Pendiente |
| D3 | Tratamiento explícito de eventos con `value` nulo y costo | Pendiente |
| D4 | Conciliación entre costo de eventos y subtotal facturado | Pendiente |
| D5 | Carga a Cassandra distribuida | Pendiente |
| D6 | Evitar tombstones por nulos | Hecho (*unset*, D-24) |
| D7 | Anomalías con historia previa | Hecho (D-22, feedback de la fase 2) |
| D8 | Piso para el MAD en series muy estables | Nuevo, pendiente |

## Fuera de alcance

| Ítem | Motivo |
|---|---|
| Ingesta de `marketing_touches`, `nps_surveys` y `resources` | No intervienen en las consultas obligatorias |
| Dashboard de visualización | El consumo se demuestra con consultas CQL |
| Modelos de ML supervisados | La analítica requerida se cubre con detección robusta de anomalías |
| Orquestación | El notebook se ejecuta completo y es idempotente |
