"""
BRONZE -> SILVER: Transformación de sales (tabla de hechos).

Renombra las claves foráneas a nomenclatura estándar del proyecto,
tipifica fecha_venta como DateType, calcula el subtotal por línea y
aplica validaciones de calidad en campos críticos.

Transformaciones aplicadas:
  - Renombre: cod_factura → factura_id, cod_sucursal → shop_id,
              cod_cliente → customer_id, cod_producto → product_id
  - fecha_venta → DateType (cast explícito)
  - subtotal = ROUND(cantidad * precio_unitario, 2)
  - Calidad: campos clave no nulos, cantidad > 0, precio > 0
"""
import sys
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from src.utils.spark_session import create_spark_session
from src.utils.config_loader import get_data_path
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


def transform_sales() -> int:
    logger.info("=== BRONZE -> SILVER | sales ===")

    spark = create_spark_session("BRONZE_to_SILVER_sales")
    bronze_path     = get_data_path("bronze",     "sales")
    silver_path     = get_data_path("silver",     "sales")
    quarantine_path = get_data_path("quarantine", "sales")

    df = spark.read.parquet(str(bronze_path))

    # ── 1. Renombrado ────────────────────────────────────────────────
    df = (df
        .withColumnRenamed("cod_factura",  "factura_id")
        .withColumnRenamed("cod_sucursal", "shop_id")
        .withColumnRenamed("cod_cliente",  "customer_id")
        .withColumnRenamed("cod_producto", "product_id")
    )

    # ── 2. Tipificación de fecha ─────────────────────────────────────
    df = df.withColumn("fecha_venta", F.col("fecha_venta").cast(DateType()))

    # ── 3. Campo derivado: subtotal por línea ────────────────────────
    df = df.withColumn(
        "subtotal",
        F.round(F.col("cantidad") * F.col("precio_unitario"), 2)
    )

    # ── 4. Validación de calidad ─────────────────────────────────────
    critical_ok = (
        F.col("factura_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("product_id").isNotNull() &
        F.col("fecha_venta").isNotNull() &
        (F.col("cantidad") > 0) &
        (F.col("precio_unitario") > 0)
    )
    valid_df      = df.filter(critical_ok)
    quarantine_df = df.filter(~critical_ok)

    q_count = quarantine_df.count()
    v_count = valid_df.count()
    logger.info(f"Calidad — válidos: {v_count}, cuarentena: {q_count}")

    if q_count > 0:
        quarantine_path.mkdir(parents=True, exist_ok=True)
        (quarantine_df
            .withColumn("_quarantine_reason",
                        F.lit("campos clave nulos o cantidad/precio_unitario inválido"))
            .write.mode("overwrite").option("compression", "snappy")
            .parquet(str(quarantine_path)))

    # ── 5. Metadatos ─────────────────────────────────────────────────
    valid_df = (valid_df
        .withColumn("_silver_ts",    F.current_timestamp())
        .withColumn("_source_layer", F.lit("bronze"))
    )

    # ── 6. Columnas finales ──────────────────────────────────────────
    silver_cols = [
        "factura_id", "shop_id", "customer_id", "product_id",
        "fecha_venta", "cantidad", "precio_unitario", "subtotal",
        "_loadtime", "_bronze_ts", "_silver_ts", "_source_layer",
    ]
    final_cols = [c for c in silver_cols if c in valid_df.columns]

    silver_path.mkdir(parents=True, exist_ok=True)
    (valid_df.select(final_cols)
        .write.mode("overwrite").option("compression", "snappy")
        .parquet(str(silver_path)))

    logger.info(f"Silver sales escrito — {v_count} registros.")
    spark.stop()
    return v_count


if __name__ == "__main__":
    transform_sales()
