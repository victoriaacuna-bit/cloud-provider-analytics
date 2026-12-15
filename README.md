# Cloud Provider Analytics

**Proyecto Integrador · Minería de Datos II · ISTEA · 2.º cuatrimestre 2026**
Profesor: Diego Mosquera · Autora: Victoria Acuña · Modalidad: individual

Plataforma de datos para un proveedor de nube: ingesta batch y streaming con PySpark, Data Lake en Parquet (Landing → Bronze → Silver → Gold), detección de anomalías de costo y serving en Cassandra/AstraDB para FinOps, Soporte y Producto.

---

## Estado del proyecto

| Fase | Fecha | Estado |
|---|---|---|
| Fase 1 · Diseño y fundación | 07/10/2026 | Entregada (v1.0) |
| Fase 2 · Pipeline end-to-end mínimo | 18/11/2026 | Entregada (v2.0) |
| Fase 3 · MVP integrado | 13/12/2026 | **Entregada (v3.0)** |

## Video y presentación

- **Video explicativo:** [ver en Google Drive](https://drive.google.com/file/d/16WGahXhTPsJBbH7Pea2YEflzYlwPj_lc/view?usp=drive_link)
- **Presentación ejecutiva:** [`docs/Presentacion_final.pdf`](docs/Presentacion_final.pdf)

## Qué resuelve

Cinco consultas de negocio, respondidas desde Cassandra leyendo una sola partición cada una:

| # | Consulta | Tabla |
|---|---|---|
| 1 | Costos y requests diarios por organización y servicio en un rango de fechas | `org_daily_usage_by_service` |
| 2 | Top-N servicios por costo acumulado en los últimos 14 días | `top_services_by_org_14d` |
| 3 | Tickets críticos y tasa de SLA breach por día, últimos 30 días | `tickets_daily_by_severity` |
| 4 | Revenue mensual con créditos e impuestos, normalizado a USD | `revenue_by_org_month` |
| 5 | Tokens GenAI y costo estimado por día | `genai_tokens_by_org_date` |

## Resultados de la ejecución de referencia

| Control | Resultado |
|---|---|
| Eventos Landing → Bronze | 43.200 → 43.200 (0 descartados con watermark medido de 1.441 h) |
| Bronze → Silver / Quarantine | 42.989 / 211 |
| Correcciones de calidad | 2.038 unidades imputadas · 160 FX corregidos · 1 NPS y 40 CSAT fuera de escala |
| Conciliación de costo Silver = Gold | 148.351,58 USD |
| Anomalías de costo (historia previa) | 258 de 9.216 días-servicio evaluados |
| Filas en Cassandra (7 tablas) | 40.514, iguales a Gold, 0 fallos |
| Pruebas | 17 de 17 OK |
| Idempotencia | 25 de 25 conteos iguales tras re-ejecutar todo |

Detalle completo: `evidence/final/run_summary.json`.

## Quickstart

### Requisitos

| Herramienta | Versión |
|---|---|
| Google Colab | Runtime estándar Python 3 |
| PySpark | 4.0.x (`pip install pyspark`) |
| cassandra-driver | 3.29 o superior (`pip install cassandra-driver`) |
| DataStax Astra DB | Base Serverless (plan gratuito) |

### Pasos

1. **Datos.** Copiar el dataset en Google Drive según [`data/README.md`](data/README.md).
2. **Astra DB.** Crear una base Serverless, agregar el keyspace `cloud_analytics`, generar un Application Token (rol *Database Administrator*) y descargar el Secure Connect Bundle en `<BASE>/secrets/` de Drive.
3. **Secretos.** En Colab, panel 🔑 *Secretos*: crear `ASTRA_TOKEN` con el token y habilitar el acceso al notebook.
4. **Configuración (opcional).** Copiar [`config/pipeline_config.example.json`](config/pipeline_config.example.json) como `<BASE>/pipeline_config.json` y ajustar rutas o parámetros. Sin ese archivo se usan los valores por defecto. La ruta base se cambia con la variable de entorno `CPA_BASE`.
5. **Ejecución.** Abrir [`notebooks/03_pipeline_final.ipynb`](notebooks/03_pipeline_final.ipynb) en Colab y usar *Entorno de ejecución → Ejecutar todas*. Tiempo aproximado: 35 minutos.
6. **Verificación.** La sección 7 debe mostrar 17 de 17 pruebas OK y la sección 8 `igual = True` en todas las filas. La sección 9 descarga las evidencias en un `.zip`.

**Modo sin Cassandra:** con `"run_serving": false` en la configuración, el pipeline corre completo hasta Gold, incluidas las pruebas y la idempotencia, sin conectarse a Astra.

### Limpieza y reinicio

La sección 10 cierra las conexiones. Para empezar de cero, descomentar sus líneas: borran el lake local y los checkpoints y vacían las tablas (`TRUNCATE`). Landing nunca se modifica.

### Problemas frecuentes

| Síntoma | Solución |
|---|---|
| `No encuentro LANDING` | Revisar `CPA_BASE` o `landing_relpath` |
| `No encuentro el bundle` | Revisar que el `.zip` coincida con `astra_scb_relpath` |
| `HTTP Error 401` / `Unable to connect to the metadata service` | La base está hibernada o el bundle venció: reanudar la base en Astra (*Resume*) y descargar un bundle nuevo |
| `Unable to load a default connection class` | `!apt-get -qq install -y libev4 libev-dev` y reinstalar `cassandra-driver` |
| Error de autenticación | Generar un token nuevo y actualizar el secreto `ASTRA_TOKEN` |

## Estructura del repositorio

```
cloud-provider-analytics/
├── README.md                 Este archivo
├── DECISIONS.md              Decisiones D-01 a D-25
├── .gitignore
├── config/                   Ejemplo de configuración (sin credenciales)
├── cql/                      DDL de las 7 tablas y las consultas
├── docs/                     Documentación técnica, arquitectura, gobierno, backlog y presentación.
├── notebooks/
│   ├── 01_exploracion_landing.ipynb   Fase 1: perfilado
│   ├── 02_pipeline_end_to_end.ipynb   Fase 2: pipeline mínimo
│   └── 03_pipeline_final.ipynb        Fase 3: MVP completo
├── evidence/                 Evidencias de ejecución (fase 2 y final)
└── data/                     Instrucciones para obtener los datos
```

## Documentación

| Documento | Contenido |
|---|---|
| [`docs/documentacion_tecnica.md`](docs/documentacion_tecnica.md) | Arquitectura final, diccionario de datos, modelo de serving, calidad, analítica, pruebas y limitaciones |
| [`docs/arquitectura_v3.png`](docs/arquitectura_v3.png) | Arquitectura final |
| [`DECISIONS.md`](DECISIONS.md) | Decisiones técnicas, alternativas y trade-offs |
| [`docs/gobierno.md`](docs/gobierno.md) | Controles, metadatos, linaje, responsabilidades y acceso |
| [`docs/backlog.md`](docs/backlog.md) | Estado del backlog y próximos pasos |
| [`docs/diseno_entrega1.md`](docs/diseno_entrega1.md) | Diseño original (fase 1) |

## Seguridad

El repositorio no contiene credenciales. El token de Astra vive en los Secretos de Colab y el Secure Connect Bundle en Drive; ambos están excluidos por `.gitignore`.
