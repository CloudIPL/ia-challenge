"""
Unit tests para BRONZE -> SILVER: transformaciones de limpieza y calidad.
Valida trim, lowercase, deduplicación, filtrado de nulos y metadatos técnicos.
"""
import sys
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("test_bronze_to_silver")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


@pytest.fixture
def bronze_customers(spark):
    data = [
        (1, "  Alice Pérez  ", "Alice@Example.COM", "activo"),
        (2, "Bob García",      "bob@example.com",   "inactivo"),
        (2, "Bob García",      "bob@example.com",   "inactivo"),  # duplicado
        (None, "Ghost User",   "ghost@example.com", "activo"),    # id nulo → cuarentena
    ]
    return spark.createDataFrame(
        data, ["customer_id", "nombre_cliente", "email", "estado"]
    )


@pytest.fixture
def bronze_sales(spark):
    data = [
        (1, 1, 1, 1, "2025-06-01", 2, 10.0),
        (2, 1, 2, 2, "2025-06-02", 3, 15.0),
        (3, None, 1, 1, "2025-06-03", 1, 8.0),   # shop_id nulo — no crítico
        (4, 2, None, 1, "2025-06-04", 1, 5.0),    # customer_id nulo → cuarentena
    ]
    return spark.createDataFrame(
        data, ["factura_id", "shop_id", "customer_id", "product_id", "fecha_venta", "cantidad", "precio_unitario"]
    )


# ── customers ──────────────────────────────────────────────
def test_drop_duplicates(bronze_customers):
    df = bronze_customers.dropDuplicates(["customer_id"])
    # 1, 2 (dedup), None → 3 filas distintas por customer_id
    assert df.count() == 3


def test_filter_null_customer_id(bronze_customers):
    df = bronze_customers.filter(F.col("customer_id").isNotNull())
    assert df.count() == 3   # 2 únicos + 1 duplicado, todos no-nulos


def test_email_lowercase(bronze_customers):
    df = bronze_customers.withColumn("email", F.lower(F.col("email")))
    emails = [r.email for r in df.collect()]
    assert all(e == e.lower() for e in emails)


def test_trim_strings(bronze_customers):
    df = bronze_customers.withColumn("nombre_cliente", F.trim(F.col("nombre_cliente")))
    nombres = [r.nombre_cliente for r in df.collect()]
    assert all(n == n.strip() for n in nombres)


def test_metadata_column(bronze_customers):
    df = bronze_customers.withColumn("_silver_ts", F.current_timestamp())
    assert "_silver_ts" in df.columns


def test_quality_filter_customers(bronze_customers):
    """Filas con customer_id nulo deben ir a cuarentena, no al Silver."""
    ok = F.col("customer_id").isNotNull() & F.col("nombre_cliente").isNotNull()
    valid = bronze_customers.filter(ok)
    quarantine = bronze_customers.filter(~ok)
    assert quarantine.count() == 1
    assert valid.count() == 3


# ── sales ───────────────────────────────────────────────────
def test_subtotal_calculation(bronze_sales):
    df = bronze_sales.withColumn("subtotal", F.round(F.col("cantidad") * F.col("precio_unitario"), 2))
    assert "subtotal" in df.columns
    row = df.filter(F.col("factura_id") == 1).collect()[0]
    assert abs(row["subtotal"] - 20.0) < 0.01


def test_quality_filter_sales(bronze_sales):
    """Filas con customer_id nulo deben ir a cuarentena."""
    ok = (
        F.col("factura_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("product_id").isNotNull() &
        (F.col("cantidad") > 0) &
        (F.col("precio_unitario") > 0)
    )
    valid = bronze_sales.filter(ok)
    quarantine = bronze_sales.filter(~ok)
    assert quarantine.count() == 1  # factura_id=4 tiene customer_id nulo
    assert valid.count() == 3
