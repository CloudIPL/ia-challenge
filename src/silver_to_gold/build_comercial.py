"""
SILVER -> GOLD: Dataset analítico `comercial`.

Une las cuatro tablas Silver (sales como hechos + customers, products,
shops como dimensiones) y produce:

  1. data/gold/comercial/  — Parquet (fuente de verdad analítica)
  2. dashboard/data/comercial_dashboard.json  — JSON pre-agregado para el dashboard HTML

GRANULARIDAD:
  Una fila = una línea de venta (factura × producto × cliente × tienda × fecha)

JOINS:
  - LEFT JOIN con customers  (customer_id)
  - LEFT JOIN con products   (product_id)
  - LEFT JOIN con shops      (shop_id) ← LEFT porque cod_sucursal=4 no existe en shops;
    se conservan las ventas con shop_id=4 sin perder datos (nombre_sucursal = null).

SALIDAS:
  - Parquet Gold:  data/gold/comercial/
  - JSON dashboard: dashboard/data/comercial_dashboard.json
    Contiene: kpi, tendencia_diaria (30 días), ventas_por_tienda, ventas_por_producto
"""
import sys
import json
import logging
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from src.utils.spark_session import create_spark_session
from src.utils.config_loader import get_data_path, PROJECT_ROOT
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

DASHBOARD_JSON = PROJECT_ROOT / "dashboard" / "data" / "comercial_dashboard.json"


def build_comercial() -> int:
    """
    Construye el dataset Gold `comercial` y el artefacto JSON para el dashboard.

    Returns:
        Número de filas del dataset final.
    """
    logger.info("=== SILVER -> GOLD | comercial ===")

    spark = create_spark_session("SILVER_to_GOLD_comercial")

    # ── 1. Lectura de capas Silver ───────────────────────────────────
    logger.info("Leyendo capas Silver...")
    sales     = spark.read.parquet(str(get_data_path("silver", "sales")))
    customers = spark.read.parquet(str(get_data_path("silver", "customers")))
    products  = spark.read.parquet(str(get_data_path("silver", "products")))
    shops     = spark.read.parquet(str(get_data_path("silver", "shops")))

    # ── 2. Joins ─────────────────────────────────────────────────────
    logger.info("Construyendo joins...")
    df = (
        sales.alias("s")
        .join(customers.alias("c"),  F.col("s.customer_id") == F.col("c.customer_id"), "left")
        .join(products.alias("p"),   F.col("s.product_id")  == F.col("p.product_id"),  "left")
        .join(shops.alias("sh"),     F.col("s.shop_id")     == F.col("sh.shop_id"),    "left")
    )

    # ── 3. Selección de columnas + campos derivados ──────────────────
    comercial = df.select(
        # Transacción
        F.col("s.factura_id"),
        F.col("s.fecha_venta"),
        # Cliente
        F.col("s.customer_id"),
        F.col("c.nombre_cliente"),
        F.col("c.estado").alias("estado_cliente"),
        # Producto
        F.col("s.product_id"),
        F.col("p.nombre_producto"),
        F.col("p.marca"),
        F.col("p.precio_catalogo"),
        # Tienda
        F.col("s.shop_id"),
        F.col("sh.nombre_sucursal"),
        F.col("sh.ciudad"),
        # Métricas
        F.col("s.cantidad"),
        F.col("s.precio_unitario"),
        F.col("s.subtotal"),
        # Campo derivado: descuento % respecto al precio de catálogo
        F.round(
            F.when(
                F.col("p.precio_catalogo").isNotNull() & (F.col("p.precio_catalogo") > 0),
                (F.col("p.precio_catalogo") - F.col("s.precio_unitario"))
                / F.col("p.precio_catalogo") * 100
            ).otherwise(None),
            2
        ).alias("descuento_pct"),
        # Trazabilidad
        F.current_timestamp().alias("_pipeline_ts"),
    )

    record_count = comercial.count()
    logger.info(f"Dataset comercial: {record_count} filas")

    # ── 4. Escritura Gold (Parquet) ──────────────────────────────────
    gold_path = get_data_path("gold", "comercial")
    gold_path.mkdir(parents=True, exist_ok=True)
    (comercial
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(gold_path)))
    logger.info(f"Gold Parquet escrito en: {gold_path}")

    # ── 5. JSON para dashboard ───────────────────────────────────────
    _generate_dashboard_json(comercial)

    spark.stop()
    return record_count


def _generate_dashboard_json(comercial) -> None:
    """
    Construye y escribe el JSON de agregaciones para el dashboard HTML.

    Secciones:
      - kpi.total_vendido
      - tendencia_diaria (últimos 30 días)
      - ventas_por_tienda (para gráfico de pastel)
      - ventas_por_producto (para gráfico de barras)
    """
    logger.info("Generando artefacto JSON para el dashboard...")
    comercial.cache()

    # KPI: total vendido global
    total_vendido = (
        comercial
        .agg(F.round(F.sum("subtotal"), 2).alias("total"))
        .collect()[0]["total"] or 0.0
    )

    # Tendencia diaria — últimos 30 días desde la fecha máxima
    max_date = comercial.agg(F.max("fecha_venta")).collect()[0][0]
    tendencia_rows = (
        comercial
        .filter(F.col("fecha_venta") >= F.date_sub(F.lit(str(max_date)), 30))
        .groupBy("fecha_venta")
        .agg(F.round(F.sum("subtotal"), 2).alias("total_dia"))
        .orderBy("fecha_venta")
        .collect()
    )

    # Por tienda — para gráfico de pastel
    tienda_rows = (
        comercial
        .groupBy("nombre_sucursal")
        .agg(F.round(F.sum("subtotal"), 2).alias("total_tienda"))
        .orderBy(F.col("total_tienda").desc())
        .collect()
    )

    # Por producto — para gráfico de barras
    producto_rows = (
        comercial
        .groupBy("nombre_producto")
        .agg(
            F.round(F.sum("subtotal"), 2).alias("total_producto"),
            F.sum("cantidad").alias("unidades"),
        )
        .orderBy(F.col("total_producto").desc())
        .collect()
    )

    payload = {
        "generado_en": datetime.now().isoformat(timespec="seconds"),
        "kpi": {
            "total_vendido": float(total_vendido),
        },
        "tendencia_diaria": [
            {"fecha": str(r["fecha_venta"]), "total": float(r["total_dia"])}
            for r in tendencia_rows
        ],
        "ventas_por_tienda": [
            {
                "tienda": r["nombre_sucursal"] or "Sin sucursal",
                "total": float(r["total_tienda"]),
            }
            for r in tienda_rows
        ],
        "ventas_por_producto": [
            {
                "producto": r["nombre_producto"] or "Sin producto",
                "total":    float(r["total_producto"]),
                "unidades": int(r["unidades"]),
            }
            for r in producto_rows
        ],
    }

    DASHBOARD_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(DASHBOARD_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)

    logger.info(f"JSON del dashboard escrito en: {DASHBOARD_JSON}")
    logger.info(
        f"  KPI total: ${payload['kpi']['total_vendido']:,.2f} | "
        f"días: {len(payload['tendencia_diaria'])} | "
        f"tiendas: {len(payload['ventas_por_tienda'])} | "
        f"productos: {len(payload['ventas_por_producto'])}"
    )
    comercial.unpersist()


if __name__ == "__main__":
    build_comercial()
