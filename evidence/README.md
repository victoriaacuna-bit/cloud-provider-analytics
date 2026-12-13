# Evidencias de ejecución

## Final (`evidence/final/`)

Generadas por `notebooks/03_pipeline_final.ipynb` (sección 9, archivo `evidence.zip`).

| Archivo | Contenido |
|---|---|
| `run_<RUN_ID>.log` | Log completo de la ejecución |
| `run_summary.json` | Conteos por capa, watermark, reglas, conciliaciones, anomalías, serving, pruebas, idempotencia y tamaños |
| `simulacion_watermark.csv` | Eventos descartados según el watermark |
| `quarantine_muestra.csv` | Muestra de registros en quarantine con su motivo |
| `anomalias_comparacion.csv` | Anomalías con historia previa vs. serie completa |
| `q1_costos_rango.csv` … `q5_genai_diario.csv` | Resultados de las cinco consultas desde Cassandra |
| `tests_report.csv` | Resultado de las 17 pruebas |
| `idempotencia.csv` | Conteos antes y después de re-ejecutar todo |
| `tamanos_rutas.csv` | Archivos, particiones y MB por tabla |
| `cql/` | DDL y consultas generados con los parámetros de la ejecución |
| `captura_cql_console_q1.png`,`captura_cql_console_q2.png`, `captura_cql_console_q3.png`,`captura_cql_console_q4.png`,`captura_cql_console_q5.png` | Consultas ejecutadas en la CQL Console de Astra |

## Fase 2 (raíz de `evidence/`)

Evidencias del 18/11/2026, generadas por `notebooks/02_pipeline_end_to_end.ipynb`: log, `run_summary.json`, simulación de watermark, muestra de quarantine, consultas Q1 y Q2, idempotencia, tamaños y captura de la CQL Console.
