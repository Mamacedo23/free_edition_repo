import pytest
from pyspark.testing import assertDataFrameEqual

from bundle_fe.etl import (
    clasificar_tipo_documento,
    mapear_estado,
    separar_cliente_code,
    transformar_compras,
)


@pytest.mark.parametrize(
    "estado, esperado",
    [
        (1, "Creado"),
        (2, "En Curso"),
        (9, "No definido"),  # Código no definido
        (None, "No definido"),  # Valor nulo
    ],
)
def test_mapear_estado(spark, estado, esperado):
    """Verifica que mapear_estado() traduce cada código a su descripción."""
    df_test = mapear_estado(spark.createDataFrame([(estado,)], "estado INT"))
    resultado = df_test.collect()[0]["estado"]
    assert resultado == esperado


@pytest.mark.parametrize(
    "cliente_code, cliente_id, num_documento",
    [
        ("101 - 12345678", 101, "12345678"),  # DNI de 8 dígitos: queda igual
        ("102 - 1234567", 102, "01234567"),  # 7 dígitos: se rellena con un 0
        pytest.param(
            "103 - 20123456789", 103, "2012345678", marks=pytest.mark.xfail(strict=True, reason="Error intencional")
        ),  # RUC de 11 dígitos: no se recorta
        (" 104 -  87654321 ", 104, "87654321"),  # espacios sobrantes: se limpian con trim
    ],
)
def test_separar_cliente_code(spark, cliente_code, cliente_id, num_documento):
    df_test = separar_cliente_code(spark.createDataFrame([(cliente_code,)], "cliente_code STRING"))
    # .collect() ejecuta el DataFrame y trae TODAS las filas al driver como lista de Row;
    # .collect()[0] toma la primera fila de esa lista (cuidado: con DataFrames grandes
    # puede agotar la memoria del driver). .first() devuelve directamente el primer Row
    # sin traer el resto, por eso se usa aquí. El Row se lee como dict: resultado['col'].
    resultado = df_test.first()
    assert resultado["cliente_id"] == cliente_id
    assert resultado["num_documento"] == num_documento


@pytest.mark.parametrize(
    "num_documento, esperado",
    [
        ("12345678", "DNI"),  # 8 dígitos
        ("10123456789", "RUC10"),  # 11 dígitos, empieza por 10
        ("20123456789", "RUC20"),  # 11 dígitos, empieza por 20
        ("99123456789", None),  # 11 dígitos, pero no empieza por 10 ni 20
        ("123456789", None),  # largo que no es ni DNI ni RUC
        (None, None),  # documento nulo
    ],
)
def test_clasificar_tipo_documento(spark, num_documento, esperado):
    """Verifica que clasificar_tipo_documento() asigna DNI, RUC10, RUC20 o null."""
    df_test = clasificar_tipo_documento(spark.createDataFrame([(num_documento,)], "num_documento STRING"))
    assert df_test.first()["tipo_documento"] == esperado


def test_transformar_compras(spark):
    """Verifica la cadena completa: estado, separación del cliente_code y tipo de documento."""
    entrada = spark.createDataFrame(
        [
            (1, "101 - 1234567"),
            (5, "102 - 20123456789"),
            (9, "103 - 10987654321"),
        ],
        "estado INT, cliente_code STRING",
    )
    esperado = spark.createDataFrame(
        [
            ("Creado", "101 - 1234567", 101, "01234567", "DNI"),
            ("Entregado", "102 - 20123456789", 102, "20123456789", "RUC20"),
            ("No definido", "103 - 10987654321", 103, "10987654321", "RUC10"),
        ],
        "estado STRING, cliente_code STRING, cliente_id INT, num_documento STRING, tipo_documento STRING",
    )
    assertDataFrameEqual(transformar_compras(entrada), esperado)
