"""
Unit tests para SILVER -> GOLD: construcción del dataset `comercial`.
Valida joins, cálculo de subtotales, total vendido y columnas obligatorias.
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
        .appName("test_silver_to_gold")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


@pytest.fixture
def silver_sales(spark):
    data = [
        (1, 1, 1, 1, "2025-06-01", 2, 10.0, 20.0),
        (2, 1, 2, 2, "2025-06-02", 3, 15.0, 45.0),
        (3, 2, 1, 1, "2025-06-03", 1,  8.0,  8.0),
        (4, 4, 1, 1, "2025-06-04", 2,  9.0, 18.0),  # shop_id=4, sin match en shops (LEFT JOIN)
    ]
    return spark.createDataFrame(
        data, ["factura_id", "shop_id", "customer_id", "product_id",
               "fecha_venta", "cantidad", "precio_unitario", "subtotal"]
    )


@pytest.fixture
def silver_customers(spark):
    data = [(1, "Alice Pérez", "activo"), (2, "Bob García", "inactivo")]
    return spark.createDataFrame(data, ["customer_id", "nombre_cliente", "estado"])


@pytest.fixture
def silver_products(spark):
    data = [(1, "Detergente Multiusos", 12.0), (2, "Cloro Concentrado", 18.0)]
    return spark.createDataFrame(data, ["product_id", "nombre_producto", "precio_catalogo"])


@pytest.fixture
def silver_shops(spark):
    data = [(1, "Sucursal Quito Sur", "Quito"), (2, "Sucursal Guayaquil Norte", "Guayaquil")]
    return spark.createDataFrame(data, ["shop_id", "nombre_sucursal", "ciudad"])


def _build_comercial(silver_sales, silver_customers, silver_products, silver_shops):
    return (
        silver_sales.alias("s")
        .join(silver_customers.alias("c"), F.col("s.customer_id") == F.col("c.customer_id"), "left")
        .join(silver_products.alias("p"),  F.col("s.product_id")  == F.col("p.product_id"),  "left")
        .join(silver_shops.alias("sh"),    F.col("s.shop_id")     == F.col("sh.shop_id"),     "left")
    )


def test_join_preserves_all_sales(silver_sales, silver_customers, silver_products, silver_shops):
    """LEFT JOIN no debe perder filas de sales aunque shop_id no tenga match."""
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    assert df.count() == 4  # las 4 ventas, incluyendo shop_id=4


def test_orphan_shop_id_is_null(silver_sales, silver_customers, silver_products, silver_shops):
    """shop_id=4 no existe en shops → nombre_sucursal debe ser null."""
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    row = df.filter(F.col("s.factura_id") == 4).select("sh.nombre_sucursal").collect()[0]
    assert row["nombre_sucursal"] is None


def test_subtotal_correctness(silver_sales, silver_customers, silver_products, silver_shops):
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    row = df.filter(F.col("s.factura_id") == 1).select("s.subtotal").collect()[0]
    assert abs(row["subtotal"] - 20.0) < 0.01


def test_total_vendido(silver_sales, silver_customers, silver_products, silver_shops):
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    total = df.agg(F.round(F.sum("s.subtotal"), 2)).collect()[0][0]
    assert abs(total - 91.0) < 0.01


def test_descuento_pct_calculation(silver_sales, silver_customers, silver_products, silver_shops):
    """descuento_pct = (precio_catalogo - precio_unitario) / precio_catalogo * 100."""
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    df = df.withColumn(
        "descuento_pct",
        F.round(
            F.when(
                F.col("p.precio_catalogo").isNotNull() & (F.col("p.precio_catalogo") > 0),
                (F.col("p.precio_catalogo") - F.col("s.precio_unitario")) / F.col("p.precio_catalogo") * 100
            ).otherwise(None),
            2
        )
    )
    # factura 1: precio_catalogo=12, precio_unitario=10 → descuento=16.67%
    row = df.filter(F.col("s.factura_id") == 1).select("descuento_pct").collect()[0]
    assert abs(row["descuento_pct"] - 16.67) < 0.1


def test_required_columns_present(silver_sales, silver_customers, silver_products, silver_shops):
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    cols = df.columns
    for expected in ["factura_id", "fecha_venta", "subtotal", "cantidad", "precio_unitario"]:
        assert expected in cols


def test_aggregation_by_shop(silver_sales, silver_customers, silver_products, silver_shops):
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    agg = (
        df.groupBy("sh.nombre_sucursal")
        .agg(F.round(F.sum("s.subtotal"), 2).alias("total"))
        .collect()
    )
    tiendas = {r["nombre_sucursal"]: r["total"] for r in agg}
    assert "Sucursal Quito Sur" in tiendas
    assert abs(tiendas["Sucursal Quito Sur"] - 65.0) < 0.01  # facturas 1+2+3 van a shop 1


def test_aggregation_by_product(silver_sales, silver_customers, silver_products, silver_shops):
    df = _build_comercial(silver_sales, silver_customers, silver_products, silver_shops)
    agg = (
        df.groupBy("p.nombre_producto")
        .agg(F.round(F.sum("s.subtotal"), 2).alias("total"))
        .collect()
    )
    productos = {r["nombre_producto"]: r["total"] for r in agg}
    assert "Detergente Multiusos" in productos
