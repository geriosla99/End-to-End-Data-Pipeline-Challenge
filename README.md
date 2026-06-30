# RetailMax — Pipeline de Datos End-to-End
**Prueba Técnica — Ingeniería de Datos | Escenario B: Retail y Comercio Electrónico**

---

## Tabla de contenido

1. [Resumen del proyecto](#1-resumen-del-proyecto)
2. [Arquitectura elegida](#2-arquitectura-elegida)
3. [Por qué Medallion y no otras opciones](#3-por-qué-medallion-y-no-otras-opciones)
4. [Estructura de carpetas](#4-estructura-de-carpetas)
5. [Descripción de cada script](#5-descripción-de-cada-script)
6. [Modelo de datos Gold](#6-modelo-de-datos-gold)
7. [Reglas de negocio implementadas](#7-reglas-de-negocio-implementadas)
8. [Seguridad y privacidad](#8-seguridad-y-privacidad)
9. [Cómo ejecutar el pipeline](#9-cómo-ejecutar-el-pipeline)
10. [Adaptación a Azure + Databricks](#10-adaptación-a-azure--databricks)

---

## 1. Resumen del proyecto

RetailMax es una cadena de retail con presencia en 5 países (CO, MX, CL, PE, EC), 148 tiendas y canal e-commerce activo. El área de datos necesitaba un pipeline que resolviera cuatro problemas concretos:

- **Quiebres de stock**: detectar artículos que se van a quedar sin inventario en los próximos 7 días.
- **Segmentación de clientes**: calcular RFM sobre 7.2 millones de miembros para mejorar las campañas de marketing (la tasa de apertura actual es menor al 12%).
- **Análisis de devoluciones**: entender las causas de 18.000 devoluciones mensuales y qué proveedores generan más problemas.
- **Dashboard ejecutivo**: vista diaria de ventas por país, canal y categoría para la dirección comercial.

---

## 2. Arquitectura elegida

Se usó la **arquitectura Medallion (Bronze → Silver → Gold)**, que es el estándar de la industria para pipelines de datos sobre data lakes.

```
Fuente (CSV / BD transaccional)
        │
        ▼
┌───────────────┐
│    BRONZE     │  Datos crudos tal como llegan, en Parquet.
│               │  Sin transformaciones. Solo se agrega metadata
│               │  de auditoría (_ingestion_ts, _source_file).
└───────┬───────┘
        │
        ▼
┌───────────────┐
│    SILVER     │  Datos limpios, tipados y seguros.
│               │  Se aplica: casting, imputación de nulos,
│               │  estandarización de catálogos, enmascaramiento
│               │  de datos sensibles (PII).
└───────┬───────┘
        │
        ▼
┌───────────────┐
│     GOLD      │  Modelo dimensional listo para consumo.
│               │  Dimensiones (dim_*) y Hechos (fact_*).
│               │  Lógica de negocio: RFM, alertas de quiebre,
│               │  tasas de devolución, ventas netas.
└───────────────┘
        │
        ▼
  Dashboards / BI / Reportes
```

En Azure, cada capa vive en un contenedor separado de ADLS Gen2:
- `abfss://bronze@stgeralretail.dfs.core.windows.net/`
- `abfss://silver@stgeralretail.dfs.core.windows.net/`
- `abfss://gold@stgeralretail.dfs.core.windows.net/`

---

## 3. Por qué Medallion y no otras opciones

### Opción descartada 1: Pipeline directo (fuente → DW)
La alternativa más simple sería leer la fuente y escribir directo al modelo dimensional sin capas intermedias.

**Por qué no se eligió:** Si hay un error en la transformación, hay que volver a extraer desde la fuente transaccional (costoso y lento). No hay cómo auditar qué datos llegaron ni cuándo. Cualquier cambio en las reglas de negocio obliga a reextraer todo.

Con Medallion, Bronze siempre tiene los datos originales. Si Silver o Gold tienen un bug, se reprocesa solo esa capa sin tocar la fuente.

### Opción descartada 2: Lago de datos sin capas
Guardar todo en una sola capa "raw" y dejar que cada equipo haga sus propias transformaciones.

**Por qué no se eligió:** Genera inconsistencias. El equipo de marketing calcularía RFM distinto al equipo de supply chain. Las reglas de negocio se duplican y divergen con el tiempo. No hay un lugar centralizado para la lógica.

### Opción descartada 3: Data Warehouse tradicional (solo SQL)
Usar solo un motor SQL (como Synapse o BigQuery) sin capa de lake.

**Por qué no se eligió:** Para 1 millón de registros de ventas diarias que crecen, un DW puro puede volverse costoso. Además, los archivos semiestructurados o el procesamiento de big data es más natural en un lake. La arquitectura Medallion sobre ADLS + ADF permite combinar lo mejor de ambos mundos: lago para almacenamiento barato y SQL para consultas analíticas.

### Por qué sí Medallion
- **Reprocessability**: cada capa puede reprocesarse independientemente.
- **Auditoría**: Bronze guarda exactamente lo que llegó de la fuente, con timestamp.
- **Separación de responsabilidades**: limpieza en Silver, lógica de negocio en Gold.
- **Escalabilidad**: funciona igual con 1M de filas que con 1B.
- **Estándar de industria**: equipos nuevos lo entienden sin explicación adicional.

---

## 4. Estructura de carpetas

```
retailmax-pipeline/
│
├── 00_setup_and_load_postgresql.py  # Crea tablas y carga data en PostgreSQL
├── 01_generate_synthetic_data.py    # Genera los 7 CSV de fuente (alternativa local)
├── 02_bronze_ingestion.py           # CSV → Parquet Bronze (alternativa local)
├── 03_silver_processing.py          # Limpieza + PII masking → Silver
├── 04_gold_dimensions.py            # dim_productos, dim_tiendas, dim_clientes
├── 05_gold_facts.py                 # fact_ventas, fact_inventario, fact_devoluciones, fact_rfm
├── 06_validation.py                 # Checks automáticos del pipeline
├── azure_storage_helpers.py         # Helper para leer/escribir Parquet en ADLS Gen2
│
└── data/
    ├── raw/                         # CSV generados por script 01
    ├── bronze/                      # Parquet sin transformar
    │   ├── mstr_proveedores/
    │   ├── mstr_articulos/
    │   ├── mstr_tiendas/
    │   ├── crm_miembros/
    │   ├── trans_ventas/
    │   ├── inv_stock_diario/
    │   └── post_devoluciones/
    ├── silver/                      # Parquet limpios
    │   ├── proveedores/
    │   ├── articulos/
    │   ├── tiendas/
    │   ├── miembros/
    │   ├── ventas/
    │   ├── inventario/
    │   └── devoluciones/
    └── gold/                        # Modelo dimensional
        ├── dim_productos/
        ├── dim_tiendas/
        ├── dim_clientes/
        ├── fact_ventas/
        ├── fact_inventario/
        ├── fact_devoluciones/
        └── fact_rfm_clientes/
```

---

## 5. Descripción de cada script

### Script 00 — Carga a PostgreSQL
Crea las 7 tablas en el PostgreSQL Flexible Server de Azure (`pgsql-retail`) e inserta ~1.85 millones de filas de datos sintéticos. Este script reemplaza al 01+02 cuando se usa la infraestructura real de Azure. ADF luego lee desde PostgreSQL y escribe a Bronze en ADLS.

### Script 01 — Generación de datos sintéticos (alternativa local)
Crea los 7 archivos CSV con datos realistas e internamente consistentes. Los foreign keys son válidos entre tablas. Se usa distribución Pareto para las ventas: el 20% de los artículos genera el 70% de las transacciones, lo cual es realista para retail.

Volúmenes generados:
| Tabla | Registros |
|---|---|
| MSTR_PROVEEDORES | 800 |
| MSTR_ARTICULOS | 5.000 |
| MSTR_TIENDAS | 150 |
| CRM_MIEMBROS | 50.000 |
| TRANS_VENTAS | 1.000.000 |
| INV_STOCK_DIARIO | 750.000 |
| POST_DEVOLUCIONES | 50.000 |

### Script 02 — Bronze Ingestion (alternativa local)
Lee cada CSV y lo escribe en formato Parquet (compresión Snappy) en la carpeta `./data/bronze/`. No aplica ninguna transformación. Solo agrega tres columnas de auditoría: `_source_file`, `_ingestion_ts`, `_source_table`. En producción, esta capa la genera ADF directamente desde PostgreSQL.

**¿Por qué Parquet?** Es el formato estándar para data lakes. Ocupa entre 5x y 10x menos espacio que CSV, permite leer solo las columnas necesarias (columnar), y tiene soporte nativo de tipos de datos.

### Script 03 — Silver Processing
Aplica todas las transformaciones de calidad sobre los datos Bronze:

- **Casting de tipos**: convierte strings a enteros, fechas, floats según corresponde.
- **Imputación de nulos**: `calificacion_calidad` se imputa con la mediana global; `rango_edad` se imputa con la moda del canal preferido del cliente.
- **Estandarización de catálogos**: género a M/F/No informado; tipo_tienda al catálogo controlado de tres valores.
- **Enmascaramiento PII**: el `id_miembro` real se reemplaza por un hash SHA-256 + salt antes de salir de la capa Bronze. El mismo salt garantiza que el hash es consistente entre tablas (los joins siguen funcionando).

### Script 04 — Gold Dimensions
Construye las tres tablas dimensión del modelo estrella:

- **dim_productos**: join de artículos con proveedores, jerarquía de categorías como campos planos (N1, N2, N3), margen estimado por categoría, surrogate key.
- **dim_tiendas**: tipo de tienda estandarizado, zona de distribución y centro de distribución asignado por país, segmento de tamaño por metros cuadrados, años en operación.
- **dim_clientes**: antigüedad en días, días sin compra, segmento de fidelización (Nuevo/Regular/Establecido/Leal).

### Script 05 — Gold Facts
Construye las cuatro tablas de hechos con las reglas de negocio del enunciado:

- **fact_ventas**: venta neta, indicador de descuento, porcentaje de descuento, flag cliente anónimo.
- **fact_inventario**: consumo promedio 14 días, cobertura en días, alerta de quiebre.
- **fact_devoluciones**: precio original de la venta, descripción legible del motivo, tasa de devolución por artículo y por categoría.
- **fact_rfm_clientes**: scores R, F, M por quintiles (1-5), segmento RFM concatenado, etiqueta del segmento.

### Script 06 — Validación
Ejecuta checks automáticos sobre el pipeline completo. Si algún check crítico falla, el script termina con código de salida 1 (útil para CI/CD o ADF Jobs).

---

## 6. Modelo de datos Gold

```
                    ┌─────────────────┐
                    │  dim_productos  │
                    │─────────────────│
                    │ sk_producto (PK)│
                    │ art_id          │
                    │ desc_art        │
                    │ desc_categ_n1   │
                    │ desc_categ_n2   │
                    │ razon_social    │
                    │ margen_est_pct  │
                    └────────┬────────┘
                             │
          ┌──────────────────┼──────────────────┐
          │                  │                  │
┌─────────┴──────┐  ┌────────┴────────┐  ┌──────┴──────────┐
│  fact_ventas   │  │fact_inventario  │  │fact_devoluciones│
│────────────────│  │─────────────────│  │─────────────────│
│ id_trans       │  │ id_snapshot     │  │ id_devolucion   │
│ fec_trans      │  │ fec_snapshot    │  │ fec_devolucion  │
│ sk_producto    │  │ sk_producto     │  │ sk_producto     │
│ sk_tienda      │  │ sk_tienda       │  │ sk_tienda       │
│ sk_cliente     │  │ stock_fisico    │  │ motivo_cod      │
│ vr_venta_neto  │  │ cobertura_dias  │  │ desc_motivo     │
│ pct_descuento  │  │ alerta_quiebre  │  │ tasa_dev_cat_pct│
└────────────────┘  └─────────────────┘  └─────────────────┘
          │
          │         ┌─────────────────┐
          │         │ fact_rfm_clientes│
          │         │─────────────────│
          │         │ id_miembro      │
          └────────►│ score_r/f/m     │
                    │ etiqueta_segmento│
                    └─────────────────┘
                             │
                    ┌────────┴────────┐        ┌──────────────┐
                    │  dim_clientes   │        │  dim_tiendas │
                    │─────────────────│        │──────────────│
                    │ sk_cliente (PK) │        │ sk_tienda(PK)│
                    │ id_miembro      │        │ id_tienda    │
                    │ genero          │        │ tipo_tienda  │
                    │ rango_edad      │        │ pais         │
                    │ canal_pref      │        │ cd_asignado  │
                    │ segm_antiguedad │        └──────────────┘
                    └─────────────────┘
```

---

## 7. Reglas de negocio implementadas

### Alerta de quiebre de stock
Una referencia genera alerta cuando se cumplen **ambas** condiciones:
1. `cobertura_dias < 7`
2. `promedio_consumo_14d > 0` (el artículo tuvo ventas en los últimos 14 días)

La cobertura se calcula como: `stock_fisico / (ventas_14d_total / 14)`

Referencias sin ventas en 14 días **no generan alerta** (aunque el stock sea cero).

### Score RFM
Se calcula sobre los últimos 90 días, solo para clientes activos (al menos 1 compra en los últimos 180 días).

| Dimensión | Cálculo | Score 5 = mejor |
|---|---|---|
| R (Recencia) | Días desde la última compra | Menor recencia = score más alto |
| F (Frecuencia) | Número de transacciones distintas | Mayor frecuencia = score más alto |
| M (Monetario) | Suma de ventas netas | Mayor valor = score más alto |

Los scores se asignan por quintiles. El segmento final se construye concatenando: `R{score_r}-F{score_f}-M{score_m}`.

Segmentos predefinidos:
| Etiqueta | Criterio |
|---|---|
| Champions | R=5, F≥4, M≥4 |
| Clientes Leales | R≥4, F≥3, M≥4 |
| Clientes Prometedores | R≥4, F≤2 |
| Clientes Potenciales | R≥3, F≥3, M≥3 |
| Clientes en Riesgo | R≤2, F≥3, M≥3 |
| Clientes Perdidos | R=1, F≤2 |

### Tasa de devolución
Se calcula como: `(unidades_devueltas / unidades_vendidas) × 100`

Se calcula a dos niveles:
- Por artículo (`tasa_devolucion_art_pct`)
- Por categoría N1 (`tasa_devolucion_cat_pct`)

### Venta neta
`vr_venta_neto = qty_vendida × precio_unitario_venta − descuento_aplicado`

El resultado se clipea a 0 (nunca puede ser negativo).

---

## 8. Seguridad y privacidad

El campo `id_miembro` es el único identificador personal directo en el sistema. Se enmascara usando **pseudoanonimización determinística**:

```python
hash = SHA-256(salt + "::" + id_miembro)[:20]
```

El mismo salt garantiza que el hash del miembro 1234 siempre es el mismo, en cualquier tabla. Esto permite hacer joins entre `fact_ventas` y `dim_clientes` sin exponer el ID real.

El ID real **solo existe en la capa Bronze**. Silver y Gold solo contienen el hash.

Este enfoque cumple con:
- Ley 1581 de 2012 (Colombia) — Protección de datos personales
- GDPR Art. 25 — Privacy by design

**Nota**: en producción, el salt se almacenaría en Azure Key Vault y se leería con `dbutils.secrets.get()` o `DefaultAzureCredential`.

---

## 9. Cómo ejecutar el pipeline

### Opción A — Con Azure (recomendada)

```bash
pip install psycopg2-binary pandas numpy faker azure-storage-blob pyarrow
```

1. Edita `00_setup_and_load_postgresql.py` y pon tu contraseña en `DB_PASSWORD`
2. Edita `azure_storage_helpers.py` y pega tu connection string en `STORAGE_CONNECTION_STRING`
3. Ejecuta:

```bash
python 00_setup_and_load_postgresql.py
# Luego ejecuta el pipeline pl_bronze_ingestion en ADF
python 03_silver_processing.py
python 04_gold_dimensions.py
python 05_gold_facts.py
python 06_validation.py
```

### Opción B — Local (sin Azure)

```bash
pip install pandas numpy faker pyarrow
```

```bash
python 01_generate_synthetic_data.py
python 02_bronze_ingestion.py
python 03_silver_processing.py
python 04_gold_dimensions.py
python 05_gold_facts.py
python 06_validation.py
```

### Tiempos esperados (laptop estándar, Opción B)
| Script | Tiempo aproximado |
|---|---|
| 01 — Generación de datos | 30–60 segundos |
| 02 — Bronze | 15–30 segundos |
| 03 — Silver | 2–4 minutos |
| 04 — Gold Dims | 30 segundos |
| 05 — Gold Facts | 3–5 minutos |
| 06 — Validación | 30 segundos |
| **Total** | **~10 minutos** |

---

## 10. Adaptación a Azure + ADF

### Flujo de datos en Azure

```
pgsql-retail (PostgreSQL 18.4)
        │
        │  ADF — pl_bronze_ingestion (7 Copy Activities)
        ▼
stgeralretail / bronze/   (ADLS Gen2 — Parquet Snappy)
        │
        │  Scripts Python con azure_storage_helpers.py
        ▼
stgeralretail / silver/   (ADLS Gen2 — Parquet Snappy)
        │
        ▼
stgeralretail / gold/     (ADLS Gen2 — Parquet Snappy)
        │
        ▼
  Power BI / Dashboard
```

### Modificar scripts para usar Azure Storage

Al inicio de `03_silver_processing.py`, `04_gold_dimensions.py` y `05_gold_facts.py`, agrega:

```python
from azure_storage_helpers import read_parquet, write_parquet, BRONZE, SILVER, GOLD

def read_bronze(table_name):
    return read_parquet(BRONZE, table_name)

def save_silver(df, table_name):
    write_parquet(df, SILVER, table_name)
```

### Trigger diario en ADF
Configurar trigger `trigger_bronze_diario` con cron `0 2 * * *` (todos los días a las 2 AM) sobre el pipeline `pl_bronze_ingestion`.
#   E n d - t o - E n d - D a t a - P i p e l i n e - C h a l l e n g e  
 