"""
Unit tests para RAW -> BRONZE: ingesta genérica.
Usa SparkSession local con datos mock. No requiere conexión a MySQL.
"""
import sys
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from pyspark.sql import SparkSession
from src.utils.config_loader import get_jdbc_url


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("test_raw_to_bronze")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


@pytest.fixture
def sample_customers(spark):
    data = [
        (1, "1705251732", "Alice Pérez",  "alice@example.com",  "099123456", "Quito",     "activo"),
        (2, "0700652068", "Bob García",   "bob@example.com",    "098765432", "Quito",     "inactivo"),
        (3, "0701613325", "Carlos Lema",  "carlos@example.com", "097654321", "Guayaquil", "activo"),
    ]
    return spark.createDataFrame(
        data,
        ["id_cliente", "identificacion", "nombre", "email", "telefono", "direccion", "estado"],
    )


def test_dataframe_count(sample_customers):
    assert sample_customers.count() == 3


def test_dataframe_schema(sample_customers):
    assert "id_cliente" in sample_customers.columns
    assert "email" in sample_customers.columns
    assert "estado" in sample_customers.columns


def test_parquet_write_read(spark, sample_customers, tmp_path):
    output = str(tmp_path / "bronze" / "customers")
    sample_customers.write.mode("overwrite").parquet(output)
    df_read = spark.read.parquet(output)
    assert df_read.count() == 3
    assert set(df_read.columns) == set(sample_customers.columns)


def test_jdbc_url_format():
    db_config = {
        "host": "www.bigdataybi.com",
        "port": 3306,
        "database": "fake",
        "options": {"useSSL": "false", "allowPublicKeyRetrieval": "true"},
    }
    url = get_jdbc_url(db_config)
    assert url.startswith("jdbc:mysql://www.bigdataybi.com:3306/fake")
    assert "useSSL=false" in url
    assert "allowPublicKeyRetrieval=true" in url
