# Cloud Provider Analytics — Documentación técnica del MVP

**Versión 3.0 · 13/12/2026 · Autora: Victoria Acuña**

Documento de referencia del producto entregado. Describe la arquitectura final, los datos de cada capa, el modelo de serving, los controles de calidad y la analítica, con los resultados de la ejecución de referencia. Las decisiones y sus alternativas están en [`DECISIONS.md`](../DECISIONS.md) (D-01 a D-25).

---

## 1. Arquitectura final

Diagrama: [`docs/arquitectura_v3.png`](arquitectura_v3.png) (fuente editable: `arquitectura_v3.drawio`).

| Capa | Componente | Implementación |
|---|---|---|
| Fuentes | 4 maestros CSV + 120 archivos JSONL de eventos | Landing inmutable en Google Drive |
| Ingesta batch | `customers_orgs`, `users`, `billing_monthly`, `support_tickets` | `spark.read` con esquema explícito, columnas técnicas y deduplicación |
| Ingesta streaming | `usage_events_stream` | Structured Streaming: esquema explícito, watermark medido (1.441 h), `dropDuplicatesWithinWatermark`, checkpoint, anti-join por `event_id` |
| Data Lake | Bronze, Silver, Gold y Quarantine | Parquet particionado, procesado en Colab y copiado a Drive |
| Analítica | Anomalías de costo | Z-score robusto con historia previa de 28 días |
| Serving | Keyspace `cloud_analytics` | 7 tablas query-first en AstraDB, cargadas con `cassandra-driver` |
| Consumo | FinOps, Soporte y Producto | 5 consultas CQL |
| Transversal | Calidad, metadatos, linaje, seguridad, observabilidad | Reglas y quarantine, `run_id`/`source_file`, secretos fuera del código, log y `run_summary.json` |

**Patrón:** Lambda (D-01). El camino batch procesa fuentes de baja frecuencia; el streaming procesa eventos continuos. Ambos usan la misma API de DataFrames.

**Ejecución:** `notebooks/03_pipeline_final.ipynb`, de punta a punta, en unos 35 minutos. Configuración en `pipeline_config.json` (D-25).

---

## 2. Data Lake

| Zona | Tabla | Grano | Partición | Filas |
|---|---|---|---|---|
| Bronze | `customers_orgs` | organización (foto por carga) | `ingest_date` | 80 |
| Bronze | `users` | usuario (foto por carga) | `ingest_date` | 800 |
| Bronze | `billing_monthly` | factura | `month` | 240 |
| Bronze | `support_tickets` | ticket (foto por carga) | `ingest_date` | 1.000 |
| Bronze | `usage_events` | evento | `event_date` | 43.200 |
| Silver | `customers_orgs` | organización | — | 80 |
| Silver | `billing_monthly` | factura | `month` | 240 |
| Silver | `support_tickets` | ticket | — | 1.000 |
| Silver | `usage_events` | evento válido | `event_date` | 42.989 |
| Silver | `usage_daily_features` | org × día × servicio | `event_date` | 11.050 |
| Quarantine | `usage_events` | evento inválido | `event_date` | 211 |
| Gold | `org_daily_usage_by_service` | org × día × servicio | `usage_date` | 11.050 |
| Gold | `top_services_by_org_14d` | org × fecha de corte × ranking | — | 15.599 |
| Gold | `tickets_by_org_date` | org × día × severidad | — | 984 |
| Gold | `tickets_daily_by_severity` | severidad × día | — | 460 |
| Gold | `revenue_by_org_month` | org × mes | — | 240 |
| Gold | `genai_tokens_by_org_date` | org × día | — | 1.131 |
| Gold | `cost_anomaly_mart` | org × día × servicio | `date` | 11.050 |

Tamaños, archivos y rutas de cada tabla: `evidence/final/tamanos_rutas.csv`.

**Promoción entre zonas:** Landing → Bronze si se lee con el esquema; Bronze → Silver si pasa las reglas de calidad (si no, a Quarantine); Silver → Gold por agregación al grano del mart, con conciliación de conteos y montos.

---

## 3. Diccionario de datos

### 3.1 Columnas técnicas (todas las tablas de Bronze)

| Columna | Tipo | Descripción |
|---|---|---|
| `ingest_ts` | timestamp | Momento de la ingesta |
| `ingest_date` | date | Fecha de la carga (partición de las fotos de maestros) |
| `source_file` | string | Archivo de Landing de origen |
| `run_id` | string | Identificador de la ejecución (`AAAAMMDDTHHMMSSZ`) |

### 3.2 Silver

**`usage_events`** (un evento válido)

| Columna | Tipo | Descripción |
|---|---|---|
| `event_id` | string | Identificador del evento (clave natural) |
| `ts` | timestamp | Momento del evento, convertido desde texto |
| `event_date` | date | Día del evento (partición) |
| `org_id`, `resource_id` | string | Organización y recurso |
| `service` | string | compute, storage, database, networking, analytics, genai |
| `region` | string | Región normalizada en minúsculas |
| `metric` | string | cpu_hours, storage_gb_hours o requests |
| `value_num` | double | Valor de la métrica, convertido desde texto |
| `unit` | string | hours, gb_hours o count (imputada si faltaba) |
| `unit_imputada` | boolean | La unidad fue imputada desde la métrica (D-17) |
| `cost_usd_increment` | double | Costo incremental del evento en USD |
| `schema_version` | int | 1 o 2 |
| `carbon_kg`, `genai_tokens` | double, bigint | Solo en schema v2 |
| `is_cost_anomaly` | boolean | Costo < −0,01 (siempre `false` en Silver: esos eventos van a Quarantine) |
| `org_name`, `industry`, `plan_tier`, `hq_region` | string | Enriquecimiento desde clientes |

**`billing_monthly`** (una factura): `invoice_id`, `org_id`, `month`, `currency`, `subtotal`, `credits` (nulo → 0), `taxes`, `exchange_rate_to_usd` (1 en USD), `fx_corregido`, `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd`, `total_facturado_usd`.

**`support_tickets`** (un ticket): `ticket_id`, `org_id`, `category`, `severity` (low, medium, high, critical), `created_at`, `resolved_at`, `csat` (1..5, fuera de escala → nulo), `csat_valido`, `sla_breached`, `is_open` (`resolved_at` nulo), `resolution_days`.

**`customers_orgs`** (una organización): atributos del CSV con `hq_region` y `plan_tier` normalizados, `nps_score` (−100..100, fuera de rango → nulo) y `nps_valido`.

**Quarantine `usage_events`:** las columnas de Bronze más `dq_reason` (reglas incumplidas separadas por `;`) y `quarantine_ts`.

### 3.3 Gold

**`org_daily_usage_by_service`**

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id`, `usage_date`, `service` | string, date, string | Grano |
| `org_name`, `plan_tier` | string | Atributos de la organización |
| `daily_cost_usd` | double | Suma de `cost_usd_increment` |
| `requests`, `cpu_hours`, `storage_gb_hours` | double | Suma de `value_num` por métrica (nulo si no hubo eventos de esa métrica) |
| `genai_tokens` | bigint | Suma de tokens (solo v2) |
| `carbon_kg` | double | Suma de carbono (solo v2) |
| `events` | bigint | Eventos agregados |

**`top_services_by_org_14d`:** `org_id`, `as_of_date` (fecha de corte), `cost_rank` (1 = mayor costo), `service`, `cost_window_usd` (costo de los 14 días de calendario hasta la fecha de corte), `window_complete` (la ventana tiene 14 días de historia).

**`tickets_by_org_date`** y **`tickets_daily_by_severity`:** `org_id` (solo en la primera), `date` (creación del ticket), `severity`, `tickets`, `sla_breached` (cantidad), `open_tickets`, `sla_breach_rate` (`sla_breached / tickets`), `csat_avg`. La segunda incluye todos los días del período, con 0 tickets cuando no hubo.

**`revenue_by_org_month`:** `org_id`, `month`, `org_name`, `currency`, `fx_rate`, `fx_corregido`, `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd` (neto: subtotal − créditos), `total_facturado_usd` (neto + impuestos).

**`genai_tokens_by_org_date`:** `org_id`, `date`, `genai_tokens`, `genai_cost_usd` (costo diario del servicio genai), `events`, `tokens_disponibles` (falso en días v1), `cost_per_1k_tokens`.

**`cost_anomaly_mart`:** `org_id`, `date`, `service`, `daily_cost_usd`, `hist_n` (observaciones previas en la ventana), `hist_median`, `hist_mad`, `z_robusto`, `estado` (evaluado, sin_historia, mad_cero), `is_anomaly`.

---

## 4. Modelo de serving

Cada consulta de negocio lee una sola partición, sin índices secundarios ni `ALLOW FILTERING` (D-14, D-21, D-23). DDL completo en [`cql/01_schema.cql`](../cql/01_schema.cql) y consultas en [`cql/02_consultas.cql`](../cql/02_consultas.cql).

| # | Consulta | Tabla | Clave primaria | Filas por partición |
|---|---|---|---|---|
| 1 | Costos y requests diarios por org y servicio en un rango de fechas | `org_daily_usage_by_service` | `((org_id), usage_date DESC, service)` | ≤ 6 × días (~2.200/año) |
| 2 | Top-N servicios por costo en los últimos 14 días | `top_services_by_org_14d` | `((org_id, as_of_date), cost_rank)` | ≤ 6 |
| 3 | Tickets críticos y SLA breach por día, últimos 30 días | `tickets_daily_by_severity` | `((severity), date DESC)` | 1 por día (~365/año) |
| 4 | Revenue mensual con créditos e impuestos, en USD | `revenue_by_org_month` | `((org_id), month DESC)` | 12/año |
| 5 | Tokens GenAI y costo estimado por día | `genai_tokens_by_org_date` | `((org_id), date DESC)` | ~365/año |
| — | Detalle de tickets por organización | `tickets_by_org_date` | `((org_id), date DESC, severity)` | ≤ 4 × días |
| — | Anomalías de costo por organización | `cost_anomalies_by_org` | `((org_id), date DESC, service)` | ≤ 6 × días |

**Carga:** sentencias preparadas y `execute_concurrent_with_args` (concurrencia 50), tablas calificadas con el keyspace, protocolo v4 y nulos como *unset* (D-19, D-24). La clave primaria convierte cada insert en upsert: recargar no duplica.

**Resultados de la ejecución de referencia** (`evidence/final/q*.csv`):

| # | Parámetros | Resultado |
|---|---|---|
| 1 | `org_53lc58dr`, 18/08 a 31/08 | 68 filas (servicio × día) |
| 2 | `org_53lc58dr`, corte 31/08, top 3 | analytics 282,07 · genai 271,27 · compute 237,48 USD |
| 3 | `critical`, 02/08 a 31/08 | 30 filas, una por día (los días sin tickets críticos figuran con 0) |
| 4 | `org_53lc58dr` | 3 meses: junio facturado en EUR (FX 1,11), julio y agosto en USD |
| 5 | `org_pbhsahxt`, 18/08 a 31/08 | 14 días; por ejemplo, 31/08: 2.488 tokens, 24,72 USD (9,94 USD por 1.000 tokens) |

---

## 5. Calidad

| Regla | Capa | Tratamiento | Registros afectados |
|---|---|---|---|
| Esquema explícito en todas las fuentes | Bronze | Lectura sin inferencia | — |
| `event_id` no nulo y único | Bronze/Silver | Deduplicación + quarantine | 0 |
| Registro JSON corrupto | Silver | Quarantine | 0 |
| `timestamp` convertible | Silver | Quarantine | 0 |
| `value` numérico | Silver | Quarantine | 0 |
| `cost_usd_increment >= -0.01` | Silver | Quarantine + flag | 211 |
| `unit` no nula si hay `value` | Silver | Imputación desde la métrica; si no se puede, quarantine | 2.038 imputadas, 0 en quarantine |
| NPS en −100..100 | Silver | Anular y marcar | 1 |
| CSAT en 1..5 | Silver | Anular y marcar | 40 |
| FX = 1 en facturas USD | Silver | Corregir y marcar | 160 |
| `credits` nulo = 0 | Silver | Imputar | 137 |

**Conciliaciones verificadas por pruebas:** Landing = Bronze (43.200); Bronze = Silver + Quarantine (42.989 + 211); costo Silver = Gold (148.351,58 USD); tickets Silver = Gold (1.000); revenue Gold = fórmula sobre Silver; filas de cada mart = filas de su tabla en Cassandra.

---

## 6. Analítica: anomalías de costo

**Método** (D-22): para cada organización, servicio y día, z-score robusto respecto de los costos de los 28 días de calendario anteriores:

`z = 0,6745 × (costo − mediana_previa) / MAD_previo` · anomalía si `z > 3,5` · mínimo 7 observaciones previas.

**Resultados:**

| Estado | Días-servicio | Anomalías (historia previa) | Anomalías (serie completa, fase 2) | En ambos |
|---|---|---|---|---|
| Evaluado | 9.216 | 258 | 113 | 95 |
| Sin historia | 1.834 | 0 | 26 | 0 |

**Lectura:** el método nuevo conserva el 84 % de las anomalías del anterior y detecta más, porque con la serie completa los propios picos entran en la mediana y el MAD y enmascaran otros picos. Con historia previa, cada día se juzga solo contra lo que se conocía en ese momento, igual que en operación.

**Limitaciones:**
- Los primeros días de cada serie no se evalúan (`sin_historia`).
- Con pocas observaciones muy parejas, el MAD es muy chico y el puntaje se infla (por ejemplo, z = 67 con `hist_n = 7`). Mejora propuesta: un piso para el MAD.
- Solo se marcan picos hacia arriba; los costos negativos se tratan en calidad (D-09).

---

## 7. Gobierno, seguridad y observabilidad

Detalle en [`docs/gobierno.md`](gobierno.md).

- **Linaje:** `source_file` lleva de Bronze a Landing y `run_id` lleva de Cassandra a la ejecución.
- **Seguridad:** token en Secretos de Colab y bundle en Drive, ambos fuera del repositorio (`.gitignore`); los emails de `users` no salen de Bronze.
- **Observabilidad:** log por ejecución, progreso de cada micro-lote (`recentProgress`) y `run_summary.json` con conteos, watermark, reglas, conciliaciones, pruebas, idempotencia y tamaños.

---

## 8. Pruebas e idempotencia

- **17 pruebas, todas OK** (`evidence/final/tests_report.csv`): 9 unitarias sobre datos sintéticos (reglas de calidad, imputación, FX, CSAT, mediana, anomalías sin mirar el futuro, ventana del top-N) y 8 de integración sobre la ejecución real.
- **Idempotencia: 25 de 25 conteos iguales** (`evidence/final/idempotencia.csv`) tras re-ejecutar el pipeline completo: batch del mismo día, stream con el mismo checkpoint, stream con checkpoint nuevo (reproceso total), reconstrucción de Silver y Gold, y recarga de las 7 tablas de Cassandra.

---

## 9. Limitaciones y próximos pasos

| Limitación | Próximo paso |
|---|---|
| Pipeline en un notebook | Modularizar en `src/` y orquestar (Airflow o similar) |
| Carga a Cassandra desde el driver de Python | `foreachBatch` distribuido o Spark Cassandra Connector para volúmenes mayores |
| MAD muy chico infla el puntaje | Piso para el MAD y calibración del umbral con FinOps |
| Watermark de 1.441 h por el desorden del dataset | Recalcular con el desorden real de producción (el cálculo ya está parametrizado) |
| Incoherencia servicio-métrica (por ejemplo, storage con cpu_hours) | Medir su frecuencia y convertirla en regla |
| Sin capa de visualización | Tablero sobre las tablas de Cassandra |
| `nps_surveys`, `marketing_touches` y `resources` sin ingestar | Incorporarlas si se suman consultas que las necesiten |
