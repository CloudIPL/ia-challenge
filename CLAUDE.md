# CLAUDE.md

Contexto técnico completo del proyecto para iteraciones futuras con Claude u otros asistentes de IA.

---

## Propósito del proyecto

Pipeline de ingeniería de datos académico/profesional que:
- Ingiere datos desde MySQL usando PySpark + JDBC
- Aplica arquitectura Medallion (BRONZE / SILVER / GOLD)
- Construye el dataset analítico `comercial` (join de 4 tablas)
- Genera un dashboard HTML con Chart.js a partir de un JSON pre-agregado

Nombre del repositorio: **ia-challenge**
Nombre original del proyecto: Multihope

---

## Estructura final del proyecto

```
ia-challenge/
├── .env.example                          ← plantilla segura de credenciales
├── .gitignore                            ← excluye .env, data/, opencode.json, .opencode/
├── README.md                             ← documentación principal
├── CLAUDE.md                             ← este archivo
├── requirements.txt                      ← dependencias Python
├── config/
│   ├── database.yml                      ← host/port/driver (sin credenciales)
│   └── spark_config.yml                  ← parámetros Spark
├── src/
│   ├── utils/
│   │   ├── config_loader.py              ← carga .env + YAML, construye JDBC URL
│   │   └── spark_session.py              ← fábrica de SparkSession
│   ├── raw_to_bronze/
│   │   └── ingestion.py                  ← ingesta genérica parametrizable por tabla
│   ├── bronze_to_silver/
│   │   ├── customers_transform.py
│   │   ├── products_transform.py
│   │   ├── sales_transform.py
│   │   └── shops_transform.py
│   └── silver_to_gold/
│       └── build_comercial.py            ← join final + Parquet + JSON dashboard
├── dashboard/
│   ├── index.html                        ← dashboard Chart.js
│   └── data/
│       └── comercial_dashboard.json      ← generado por el pipeline
├── catalog/
│   └── comercial/
│       ├── catalog.json                  ← catálogo completo con tipos, ejemplos, relaciones
│       └── catalog.md
├── tests/
│   ├── test_raw_to_bronze.py
│   ├── test_bronze_to_silver.py
│   └── test_silver_to_gold.py
├── notebooks/
│   ├── 00_precheck.ipynb
│   ├── 01_raw_to_bronze.ipynb
│   ├── 02_bronze_to_silver.ipynb
│   └── 03_silver_to_gold_comercial.ipynb
└── data/                                 ← generado localmente, NO en git
    ├── bronze/{customers,products,sales,shops}/
    ├── silver/{customers,products,sales,shops}/
    ├── gold/comercial/
    └── quarantine/{tabla}/
```

---

## Decisiones técnicas relevantes

| Decisión | Justificación |
|---|---|
| Eliminar `databricks-labs-dqx` | No portable sin Databricks Connect. Reemplazado por validación nativa PySpark con `filter()` + `~condition` |
| JSON como puente Parquet → HTML | Un `index.html` estático no puede leer Parquet. JSON pre-agregado es portable, liviano y abre sin servidor especial con `python -m http.server` |
| `ingestion.py` genérico | Evita duplicar 4 archivos casi idénticos. Se parametriza con `table_name` |
| LEFT JOIN con `shops` | `cod_sucursal=4` no existe en `shops` (problema de integridad referencial documentado). LEFT JOIN preserva ventas sin perder datos |
| Validación nativa PySpark | `filter(condition)` para Silver, `filter(~condition)` para cuarentena. Sin dependencias externas |
| `mode("overwrite")` en todas las escrituras | Pipeline idempotente: se puede re-ejecutar sin residuos |
| Chart.js via CDN | Sin instalación. Funciona con `python -m http.server`. No requiere npm/node |

---

## Convenciones de nombres de columnas

### Bronze (nombres originales de MySQL)
```
id_cliente, nombre, email, telefono, direccion, estado, _loadtime
id_producto, nombre_producto, descripcion, precio_unitario, stock, marca
cod_factura, cod_sucursal, cod_cliente, cod_producto, fecha_venta, cantidad, precio_unitario
id_sucursal, nombre_sucursal, ciudad, latitud, longitud
```

### Silver (estandarizado para joins)
```
customers: customer_id, identificacion, nombre_cliente, email, telefono, direccion, estado
products:  product_id, nombre_producto, descripcion, precio_catalogo, stock, marca
sales:     factura_id, shop_id, customer_id, product_id, fecha_venta, cantidad, precio_unitario, subtotal
shops:     shop_id, nombre_sucursal, ciudad, latitud, longitud
```

### Columnas técnicas (prefijo `_`)
```
_loadtime       → timestamp de carga MySQL (viene en las tablas origen)
_bronze_ts      → timestamp de escritura en Bronze
_silver_ts      → timestamp de escritura en Silver
_source_layer   → lit("bronze")
_pipeline_ts    → timestamp de construcción del Gold
_quarantine_reason → motivo de rechazo en cuarentena
```

---

## Flujo RAW → BRONZE → SILVER → GOLD

```
MySQL tabla
    → Bronze Parquet  (crudo + _bronze_ts, mode=overwrite)
    → Silver Parquet  (limpio, tipificado, renombrado, calidad validada)
    → Gold comercial  (join desnormalizado, subtotal calculado)
    → JSON dashboard  (4 agregaciones para Chart.js)
```

---

## Claves de joins en Gold (`build_comercial.py`)

```python
sales.customer_id == customers.customer_id   (LEFT JOIN)
sales.product_id  == products.product_id     (LEFT JOIN)
sales.shop_id     == shops.shop_id           (LEFT JOIN)
```

Todos LEFT para no perder ventas con FKs huérfanas.

---

## Reglas de calidad por tabla

| Tabla | Campos críticos (cuarentena si nulos) | Limpiezas aplicadas |
|---|---|---|
| customers | `customer_id`, `nombre_cliente` | trim, email lowercase, tel vacío → null, dedup por customer_id |
| products | `product_id`, `nombre_producto` | trim, precio negativo → null, dedup por product_id |
| sales | `factura_id`, `customer_id`, `product_id`, `fecha_venta`, `cantidad > 0`, `precio > 0` | cast DATE, subtotal calculado |
| shops | `shop_id`, `nombre_sucursal` | trim, dedup por shop_id |

---

## Comandos clave

```bash
# Pipeline completo
python src/raw_to_bronze/ingestion.py
python src/bronze_to_silver/customers_transform.py
python src/bronze_to_silver/products_transform.py
python src/bronze_to_silver/sales_transform.py
python src/bronze_to_silver/shops_transform.py
python src/silver_to_gold/build_comercial.py

# Solo una tabla de ingesta
python src/raw_to_bronze/ingestion.py sales

# Tests
pytest tests/ -v

# Dashboard local
cd dashboard && python -m http.server 8000
# → http://localhost:8000
```

---

## Credenciales y seguridad

- Credenciales en `.env` → **NUNCA subir al repo**
- `config/database.yml` solo tiene host, port, driver → sí va al repo
- `opencode.json` expone `MYSQL_PASS` en texto plano → excluir del repo (en `.gitignore`)
- `.env.example` es la plantilla pública sin valores reales

---

## Limitaciones y supuestos

1. `cod_sucursal = 4` en `sales` no tiene match en `shops` → LEFT JOIN preserva las ventas; `nombre_sucursal` aparece como null en Gold.
2. La base de datos es de prueba: ~100 filas en `sales`, ~10 clientes, 5 productos.
3. El dashboard necesita `python -m http.server` para que `fetch()` funcione en Chrome por política CORS de `file://`.
4. PySpark requiere **Java 8 o 11** instalado en el sistema.
5. El JAR de MySQL JDBC (`mysql-connector-java-8.x.x.jar`) debe estar en el classpath de Spark.
6. El JSON de ejemplo en `dashboard/data/comercial_dashboard.json` contiene datos de demostración. El pipeline lo sobreescribe con datos reales al ejecutar `build_comercial.py`.

---

## Contexto para próximas iteraciones

Si quieres extender este proyecto, los puntos de expansión más naturales son:

- **Particionado por fecha en Gold:** `.partitionBy("fecha_venta")` en `build_comercial.py`
- **Ingesta incremental:** añadir filtro `WHERE _loadtime > last_run_timestamp` en `ingestion.py`
- **Más KPIs en el dashboard:** tasa de descuento promedio, clientes activos vs inactivos, ticket promedio
- **Notebook de exploración:** `notebooks/03_silver_to_gold_comercial.ipynb` para análisis ad-hoc con pandas
- **CI/CD:** GitHub Actions para ejecutar `pytest` en cada push
