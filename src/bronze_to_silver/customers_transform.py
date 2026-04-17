"""
BRONZE -> SILVER: Transformación de customers.

Normaliza, limpia y valida la capa Bronze de clientes.
La validación de calidad se realiza con PySpark nativo (sin dependencias externas).
Filas que fallan checks críticos van a cuarentena; el resto pasa a Silver.

Transformaciones aplicadas:
  - Renombre: id_cliente → customer_id, nombre → nombre_cliente
  - Trim en todos los campos string
  - Email a minúsculas
  - Teléfono con solo espacios → null
  - Deduplicación por customer_id
  - Calidad: customer_id y nombre_cliente no nulos/vacíos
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


def transform_customers() -> int:
    logger.info("=== BRONZE -> SILVER | customers ===")

    spark = create_spark_session("BRONZE_to_SILVER_customers")
    bronze_path    = get_data_path("bronze",     "customers")
    silver_path    = get_data_path("silver",     "customers")
    quarantine_path = get_data_path("quarantine", "customers")

    logger.info(f"Leyendo Bronze desde: {bronze_path}")
    df = spark.read.parquet(str(bronze_path))

    # ── 1. Renombrado ────────────────────────────────────────────────
    df = (df
        .withColumnRenamed("id_cliente", "customer_id")
        .withColumnRenamed("nombre",     "nombre_cliente")
    )

    # ── 2. Trim en todos los strings ─────────────────────────────────
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # ── 3. Email a minúsculas ────────────────────────────────────────
    df = df.withColumn(
        "email",
        F.when(F.col("email").isNotNull(), F.lower(F.col("email")))
    )

    # ── 4. Teléfono vacío (solo espacios) → null ─────────────────────
    # Usar coalesce para manejar nulos antes del trim
    df = df.withColumn(
        "telefono",
        F.when(
            F.col("telefono").isNull() | (F.trim(F.col("telefono")) == ""),
            None
        ).otherwise(F.trim(F.col("telefono")))
    )

    # ── 5. Deduplicación por clave primaria ──────────────────────────
    before = df.count()
    df = df.dropDuplicates(["customer_id"])
    after = df.count()
    logger.info(f"Duplicados eliminados: {before - after}")

    # ── 6. Metadatos de trazabilidad ─────────────────────────────────
    df = (df
        .withColumn("_silver_ts",    F.current_timestamp())
        .withColumn("_source_layer", F.lit("bronze"))
    )

    # ── 7. Validación de calidad (nativa PySpark) ────────────────────
    critical_ok = (
        F.col("customer_id").isNotNull() &
        F.col("nombre_cliente").isNotNull() &
        (F.trim(F.col("nombre_cliente")) != "")
    )
    valid_df      = df.filter(critical_ok)
    quarantine_df = df.filter(~critical_ok)

    q_count = quarantine_df.count()
    v_count = valid_df.count()
    logger.info(f"Calidad — válidos: {v_count}, cuarentena: {q_count}")

    if q_count > 0:
        logger.warning(f"{q_count} filas enviadas a cuarentena.")
        quarantine_path.mkdir(parents=True, exist_ok=True)
        (quarantine_df
            .withColumn("_quarantine_reason", F.lit("customer_id o nombre_cliente nulo/vacío"))
            .write.mode("overwrite").option("compression", "snappy")
            .parquet(str(quarantine_path)))

    # ── 8. Selección de columnas finales ─────────────────────────────
    silver_cols = [
        "customer_id", "identificacion", "nombre_cliente",
        "email", "telefono", "direccion", "estado",
        "_loadtime", "_bronze_ts", "_silver_ts", "_source_layer",
    ]
    final_cols = [c for c in silver_cols if c in valid_df.columns]

    silver_path.mkdir(parents=True, exist_ok=True)
    (valid_df.select(final_cols)
        .write.mode("overwrite").option("compression", "snappy")
        .parquet(str(silver_path)))

    logger.info(f"Silver customers escrito — {v_count} registros.")
    spark.stop()
    return v_count


if __name__ == "__main__":
    transform_customers()
