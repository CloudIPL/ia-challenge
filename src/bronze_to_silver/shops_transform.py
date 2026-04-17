"""
BRONZE -> SILVER: Transformación de shops (sucursales).

Normaliza nombres de columnas, limpia strings y valida calidad básica.

Transformaciones aplicadas:
  - Renombre: id_sucursal → shop_id
  - Trim en todos los campos string
  - Deduplicación por shop_id
  - Calidad: shop_id y nombre_sucursal no nulos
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


def transform_shops() -> int:
    logger.info("=== BRONZE -> SILVER | shops ===")

    spark = create_spark_session("BRONZE_to_SILVER_shops")
    bronze_path     = get_data_path("bronze",     "shops")
    silver_path     = get_data_path("silver",     "shops")
    quarantine_path = get_data_path("quarantine", "shops")

    df = spark.read.parquet(str(bronze_path))

    # ── 1. Renombrado ────────────────────────────────────────────────
    df = df.withColumnRenamed("id_sucursal", "shop_id")

    # ── 2. Trim en strings ───────────────────────────────────────────
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # ── 3. Deduplicación ─────────────────────────────────────────────
    before = df.count()
    df = df.dropDuplicates(["shop_id"])
    logger.info(f"Duplicados eliminados: {before - df.count()}")

    # ── 4. Metadatos ─────────────────────────────────────────────────
    df = (df
        .withColumn("_silver_ts",    F.current_timestamp())
        .withColumn("_source_layer", F.lit("bronze"))
    )

    # ── 5. Calidad ───────────────────────────────────────────────────
    critical_ok = (
        F.col("shop_id").isNotNull() &
        F.col("nombre_sucursal").isNotNull()
    )
    valid_df      = df.filter(critical_ok)
    quarantine_df = df.filter(~critical_ok)

    q_count = quarantine_df.count()
    v_count = valid_df.count()
    logger.info(f"Calidad — válidos: {v_count}, cuarentena: {q_count}")

    if q_count > 0:
        quarantine_path.mkdir(parents=True, exist_ok=True)
        (quarantine_df
            .withColumn("_quarantine_reason", F.lit("shop_id o nombre_sucursal nulo"))
            .write.mode("overwrite").option("compression", "snappy")
            .parquet(str(quarantine_path)))

    # ── 6. Columnas finales ──────────────────────────────────────────
    silver_cols = [
        "shop_id", "nombre_sucursal", "ciudad", "latitud", "longitud",
        "_loadtime", "_bronze_ts", "_silver_ts", "_source_layer",
    ]
    final_cols = [c for c in silver_cols if c in valid_df.columns]

    silver_path.mkdir(parents=True, exist_ok=True)
    (valid_df.select(final_cols)
        .write.mode("overwrite").option("compression", "snappy")
        .parquet(str(silver_path)))

    logger.info(f"Silver shops escrito — {v_count} registros.")
    spark.stop()
    return v_count


if __name__ == "__main__":
    transform_shops()
