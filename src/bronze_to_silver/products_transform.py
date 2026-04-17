"""
BRONZE -> SILVER: Transformación de products.

Normaliza nombres de columnas, limpia strings y valida calidad básica.

Transformaciones aplicadas:
  - Renombre: id_producto → product_id, precio_unitario → precio_catalogo
  - Trim en todos los campos string
  - Precio negativo o cero → null
  - Deduplicación por product_id
  - Calidad: product_id y nombre_producto no nulos
"""
import sys
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from src.utils.spark_session import create_spark_session
from src.utils.config_loader import get_data_path
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


def transform_products() -> int:
    logger.info("=== BRONZE -> SILVER | products ===")

    spark = create_spark_session("BRONZE_to_SILVER_products")
    bronze_path     = get_data_path("bronze",     "products")
    silver_path     = get_data_path("silver",     "products")
    quarantine_path = get_data_path("quarantine", "products")

    df = spark.read.parquet(str(bronze_path))

    # ── 1. Renombrado ────────────────────────────────────────────────
    df = (df
        .withColumnRenamed("id_producto",    "product_id")
        .withColumnRenamed("precio_unitario", "precio_catalogo")
    )

    # ── 2. Trim en strings ───────────────────────────────────────────
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # ── 3. Precio inválido → null ────────────────────────────────────
    df = df.withColumn(
        "precio_catalogo",
        F.when(F.col("precio_catalogo") > 0, F.col("precio_catalogo")).otherwise(None)
    )

    # ── 4. Deduplicación ─────────────────────────────────────────────
    before = df.count()
    df = df.dropDuplicates(["product_id"])
    logger.info(f"Duplicados eliminados: {before - df.count()}")

    # ── 5. Metadatos ─────────────────────────────────────────────────
    df = (df
        .withColumn("_silver_ts",    F.current_timestamp())
        .withColumn("_source_layer", F.lit("bronze"))
    )

    # ── 6. Calidad ───────────────────────────────────────────────────
    critical_ok = (
        F.col("product_id").isNotNull() &
        F.col("nombre_producto").isNotNull()
    )
    valid_df      = df.filter(critical_ok)
    quarantine_df = df.filter(~critical_ok)

    q_count = quarantine_df.count()
    v_count = valid_df.count()
    logger.info(f"Calidad — válidos: {v_count}, cuarentena: {q_count}")

    if q_count > 0:
        quarantine_path.mkdir(parents=True, exist_ok=True)
        (quarantine_df
            .withColumn("_quarantine_reason", F.lit("product_id o nombre_producto nulo"))
            .write.mode("overwrite").option("compression", "snappy")
            .parquet(str(quarantine_path)))

    # ── 7. Columnas finales ──────────────────────────────────────────
    silver_cols = [
        "product_id", "nombre_producto", "descripcion",
        "precio_catalogo", "stock", "marca",
        "_loadtime", "_bronze_ts", "_silver_ts", "_source_layer",
    ]
    final_cols = [c for c in silver_cols if c in valid_df.columns]

    silver_path.mkdir(parents=True, exist_ok=True)
    (valid_df.select(final_cols)
        .write.mode("overwrite").option("compression", "snappy")
        .parquet(str(silver_path)))

    logger.info(f"Silver products escrito — {v_count} registros.")
    spark.stop()
    return v_count


if __name__ == "__main__":
    transform_products()
