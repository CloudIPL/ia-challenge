"""
RAW -> BRONZE: Ingesta genérica desde MySQL.

Cada tabla se lee vía JDBC y se persiste en Parquet en la capa Bronze.
El módulo es parametrizable: recibe el nombre de la tabla y escribe en la
ruta correspondiente, evitando duplicar código por cada entidad.

Tablas soportadas: customers, products, sales, shops

Modo de escritura: overwrite — el pipeline es idempotente.
Metadato añadido: _bronze_ts (timestamp de ingesta en esta capa).
"""
import sys
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from src.utils.config_loader import load_db_config, get_jdbc_url, get_data_path
from src.utils.spark_session import create_spark_session
from pyspark.sql import SparkSession, functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

SUPPORTED_TABLES = ["customers", "products", "sales", "shops"]


def _read_table(spark: SparkSession, table_name: str, db_config: dict, jdbc_url: str):
    """Lee una tabla MySQL vía JDBC y retorna un DataFrame con _bronze_ts."""
    logger.info(
        f"Conectando a {db_config['host']}:{db_config['port']}"
        f"/{db_config['database']} — tabla: {table_name}"
    )
    df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("user", db_config["user"])
        .option("password", db_config["password"])
        .option("driver", db_config["driver"])
        .load()
    )
    return df.withColumn("_bronze_ts", F.current_timestamp())


def ingest_table(table_name: str) -> int:
    """
    Ingesta una sola tabla desde MySQL y la escribe en Bronze (Parquet).

    Args:
        table_name: Nombre de la tabla MySQL origen.

    Returns:
        Número de registros escritos.
    """
    if table_name not in SUPPORTED_TABLES:
        raise ValueError(
            f"Tabla '{table_name}' no soportada. Opciones: {SUPPORTED_TABLES}"
        )

    logger.info(f"=== RAW -> BRONZE | {table_name} ===")

    db_config = load_db_config()
    jdbc_url = get_jdbc_url(db_config)
    output_path = get_data_path("bronze", table_name)
    output_path.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session(f"RAW_to_BRONZE_{table_name}")

    try:
        df = _read_table(spark, table_name, db_config, jdbc_url)
        record_count = df.count()
        logger.info(f"Registros leídos de MySQL: {record_count}")

        (
            df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(output_path))
        )
        logger.info(f"Bronze escrito exitosamente — {record_count} registros en {output_path}")
        return record_count
    finally:
        spark.stop()


def ingest_all() -> dict:
    """
    Ingesta las cuatro tablas usando una única SparkSession compartida.
    Más eficiente que llamar ingest_table() en bucle (evita crear/destruir
    la JVM por cada tabla).

    Returns:
        Dict con {tabla: registros_escritos}.
    """
    logger.info("=== RAW -> BRONZE | todas las tablas ===")

    db_config = load_db_config()
    jdbc_url = get_jdbc_url(db_config)
    spark = create_spark_session("RAW_to_BRONZE_all")
    results = {}

    try:
        for table in SUPPORTED_TABLES:
            logger.info(f"--- Ingesta: {table} ---")
            output_path = get_data_path("bronze", table)
            output_path.mkdir(parents=True, exist_ok=True)

            df = _read_table(spark, table, db_config, jdbc_url)
            count = df.count()

            (
                df.write
                .mode("overwrite")
                .option("compression", "snappy")
                .parquet(str(output_path))
            )
            logger.info(f"Bronze/{table}: {count} registros escritos.")
            results[table] = count
    finally:
        spark.stop()

    logger.info(f"Ingesta completa: {results}")
    return results


if __name__ == "__main__":
    if len(sys.argv) > 1:
        ingest_table(sys.argv[1])
    else:
        ingest_all()
