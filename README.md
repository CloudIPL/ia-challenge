# ia-challenge

Pipeline de ingeniería de datos construido con **PySpark** sobre arquitectura **Medallion** (RAW → BRONZE → SILVER → GOLD) que ingiere cuatro tablas desde MySQL, construye el dataset analítico `comercial` y lo expone en un **dashboard HTML interactivo**.

---

## Objetivo

1. Conectarse a una base de datos MySQL real
2. Ingerir las tablas `customers`, `products`, `sales` y `shops`
3. Construir el dataset analítico `comercial` (join de las cuatro tablas)
4. Persistir el resultado en formato Parquet
5. Exportar un JSON de agregaciones para el dashboard
6. Presentar un dashboard HTML funcional con Chart.js

---

## Arquitectura general

```
MySQL (fake DB)
        │
        ▼  JDBC / PySpark
┌───────────────────────────────┐
│  BRONZE  data/bronze/{tabla}/ │  ← Parquet crudo + columna _bronze_ts
└───────────────────────────────┘
        │
        ▼  PySpark transforms (limpieza, tipificación, calidad)
┌───────────────────────────────┐
│  SILVER  data/silver/{tabla}/ │  ← Parquet limpio, renombrado, validado
└───────────────────────────────┘
        │
        ▼  PySpark joins (sales ✕ customers ✕ products ✕ shops)
┌─────────────────────────────────────┐
│  GOLD  data/gold/comercial/         │  ← Parquet analítico final
└─────────────────────────────────────┘
        │
        ▼  Export JSON
┌──────────────────────────────────────────────────┐
│  dashboard/data/comercial_dashboard.json         │
│  dashboard/index.html  (Chart.js)                │
└──────────────────────────────────────────────────┘
```

---

## Tablas de origen (base de datos `fake`)

| Tabla | PK lógica | Filas | Descripción |
|---|---|---|---|
| `customers` | `id_cliente` | ~10 | Clientes con identificación, email, estado |
| `products` | `id_producto` | ~5 | Catálogo de productos de limpieza |
| `sales` | — | ~100 | Tabla de hechos: líneas de venta por factura |
| `shops` | `id_sucursal` | 3 | Sucursales físicas en Ecuador |

> **Nota de integridad referencial:** `cod_sucursal = 4` aparece en `sales` pero no existe en `shops`. Se documenta en `catalog/comercial/catalog.json`. El pipeline usa `LEFT JOIN` para preservar esas ventas.

---

## Dataset `comercial`

**Granularidad:** una fila = una línea de venta (factura × producto × fecha × cliente × tienda)

| Columna | Origen | Descripción |
|---|---|---|
| `factura_id` | sales | Número de factura |
| `fecha_venta` | sales | Fecha de la transacción (DATE) |
| `customer_id` | sales | Clave del cliente |
| `nombre_cliente` | customers | Nombre del cliente |
| `estado_cliente` | customers | activo / inactivo |
| `product_id` | sales | Clave del producto |
| `nombre_producto` | products | Nombre del artículo |
| `marca` | products | Fabricante / proveedor |
| `precio_catalogo` | products | Precio de lista |
| `shop_id` | sales | Clave de tienda |
| `nombre_sucursal` | shops | Nombre del punto de venta |
| `ciudad` | shops | Ciudad de la sucursal |
| `cantidad` | sales | Unidades vendidas |
| `precio_unitario` | sales | Precio real cobrado |
| `subtotal` | calculado | `cantidad × precio_unitario` |
| `descuento_pct` | calculado | `(precio_catalogo - precio_unitario) / precio_catalogo × 100` |
| `_pipeline_ts` | sistema | Timestamp de ejecución del pipeline |

**Total vendido:** `SUM(subtotal)` sobre el dataset completo.

---

## Decisión técnica: Parquet → Dashboard HTML

Un `index.html` estático no puede leer Parquet directamente. Solución adoptada:

> El pipeline genera el Parquet (fuente de verdad analítica) y adicionalmente exporta **`dashboard/data/comercial_dashboard.json`**, un JSON pre-agregado con exactamente los cuatro bloques de datos que necesita el dashboard (KPI, tendencia, pie, barras). Este JSON pesa ~3 KB, no requiere servidor especial y funciona en cualquier máquina.

---

## Instalación

```bash
# 1. Clonar
git clone https://github.com/tuusuario/ia-challenge.git
cd ia-challenge

# 2. Crear y activar entorno virtual
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# 3. Instalar dependencias
pip install -r requirements.txt

# 4. Configurar credenciales
cp .env.example .env
# Editar .env: añadir DB_USER y DB_PASSWORD

# 5. JDBC de MySQL (requerido por PySpark)
# Descargar mysql-connector-java-8.x.x.jar de:
# https://dev.mysql.com/downloads/connector/j/
# Moverlo a ~/.ivy2/jars/ o añadir la ruta en spark_config.yml
```

---

## Ejecución del pipeline

```bash
# ── Paso 1: RAW → BRONZE (ingesta desde MySQL) ──────────
python src/raw_to_bronze/ingestion.py              # todas las tablas
python src/raw_to_bronze/ingestion.py customers    # solo una tabla

# ── Paso 2: BRONZE → SILVER (limpieza y calidad) ────────
python src/bronze_to_silver/customers_transform.py
python src/bronze_to_silver/products_transform.py
python src/bronze_to_silver/sales_transform.py
python src/bronze_to_silver/shops_transform.py

# ── Paso 3: SILVER → GOLD (join + dataset comercial) ────
python src/silver_to_gold/build_comercial.py
# → escribe data/gold/comercial/ (Parquet)
# → escribe dashboard/data/comercial_dashboard.json
```

---

## Ver el dashboard

```bash
cd dashboard
python -m http.server 8000
# Abrir http://localhost:8000 en el navegador
```

El dashboard muestra:
- 💰 **KPI:** total vendido en USD
- 📈 **Tendencia diaria** de los últimos 30 días (línea)
- 🏪 **Participación por tienda** (gráfico de pastel)
- 📦 **Ventas por producto** (barras horizontales)

---

## Tests

```bash
pytest tests/ -v
```

Los tests usan `SparkSession.builder.master("local[1]")` y datos mock. No requieren conexión a MySQL ni archivos Parquet previos.

---

## Regenerar resultados

Para re-ejecutar el pipeline de cero:

```bash
rm -rf data/                            # eliminar datos locales
python src/raw_to_bronze/ingestion.py
python src/bronze_to_silver/customers_transform.py
python src/bronze_to_silver/products_transform.py
python src/bronze_to_silver/sales_transform.py
python src/bronze_to_silver/shops_transform.py
python src/silver_to_gold/build_comercial.py
```

---

## Consideraciones de seguridad

| Elemento | Tratamiento |
|---|---|
| `.env` | En `.gitignore`. Contiene `DB_USER` y `DB_PASSWORD`. Nunca se sube al repo. |
| `.env.example` | Plantilla pública sin credenciales reales. Sí se sube al repo. |
| `config/database.yml` | Solo host, port y driver. Sin credenciales. Sí se sube al repo. |
| `opencode.json` | Contiene credenciales en texto plano. En `.gitignore`. Nunca se sube. |
| `data/` | Datos generados localmente. En `.gitignore`. Nunca se sube. |

---

## Estructura del repositorio

```
ia-challenge/
├── .env.example          ← plantilla de credenciales
├── .gitignore
├── README.md
├── CLAUDE.md             ← contexto para asistentes de IA
├── requirements.txt
├── config/               ← parámetros de conexión y Spark
├── src/
│   ├── utils/            ← config_loader, spark_session
│   ├── raw_to_bronze/    ← ingesta genérica
│   ├── bronze_to_silver/ ← transformaciones por tabla
│   └── silver_to_gold/   ← join final + export JSON
├── dashboard/
│   ├── index.html        ← dashboard Chart.js
│   └── data/
│       └── comercial_dashboard.json
├── catalog/comercial/    ← documentación del modelo de datos
├── tests/                ← pruebas unitarias PySpark local
└── notebooks/            ← exploración interactiva por capa
```

---

## Tecnologías

- **Python 3.10+**
- **PySpark 3.5.1** — procesamiento distribuido
- **PyArrow / Parquet** — formato de almacenamiento analítico
- **python-dotenv / PyYAML** — configuración desacoplada
- **Chart.js 4.4** — visualización web (CDN, sin instalación)
- **pytest** — pruebas unitarias

---

*Proyecto desarrollado como ejercicio final de ingeniería de datos asistida por IA.*
