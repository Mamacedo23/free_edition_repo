"""Transformaciones de la capa silver de compras.

Cada función recibe un DataFrame y devuelve otro: no leen ni escriben tablas,
no usan dbutils ni widgets. Eso queda en main(), así la lógica se puede testear
con un Spark local.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ESTADOS = {
    1: "Creado",
    2: "En Curso",
    3: "Programado",
    4: "Cancelado",
    5: "Entregado",
}
ESTADO_NO_DEFINIDO = "No definido"
LARGO_DNI = 8
LARGO_RUC = 11


def mapear_estado(df: DataFrame) -> DataFrame:
    """Convierte el código numérico de `estado` (1-5) en texto; el resto pasa a 'No definido'."""
    expr = F.lit(ESTADO_NO_DEFINIDO)
    for codigo, texto in reversed(ESTADOS.items()):
        expr = F.when(F.col("estado") == codigo, texto).otherwise(expr)
    return df.withColumn("estado", expr)


def separar_cliente_code(df: DataFrame) -> DataFrame:
    """Separa `cliente_code` ('<id> - <documento>') en `cliente_id` y `num_documento`.

    El documento se rellena con ceros a la izquierda hasta 8 dígitos solo si es más corto:
    F.lpad recorta los textos más largos, y eso convertiría un RUC de 11 dígitos en un DNI.
    """
    partes = F.split(F.col("cliente_code"), " - ")
    documento = F.trim(partes.getItem(1))
    relleno = F.lpad(documento, LARGO_DNI, "0")
    return df.withColumns(
        {
            "cliente_id": F.trim(partes.getItem(0)).cast("integer"),
            "num_documento": F.when(F.length(documento) < LARGO_DNI, relleno).otherwise(documento),
        }
    )


def clasificar_tipo_documento(df: DataFrame) -> DataFrame:
    """Añade `tipo_documento`: DNI (8 dígitos), RUC10 / RUC20 (11 dígitos con ese prefijo) o null."""
    doc = F.col("num_documento")
    es_ruc = F.length(doc) == LARGO_RUC
    return df.withColumn(
        "tipo_documento",
        F.when(F.length(doc) == LARGO_DNI, "DNI")
        .when(es_ruc & doc.startswith("10"), "RUC10")
        .when(es_ruc & doc.startswith("20"), "RUC20")
        .otherwise(F.lit(None).cast("string")),
    )


def transformar_compras(df: DataFrame) -> DataFrame:
    """Encadena las reglas de silver en el orden en que dependen unas de otras."""
    return df.transform(mapear_estado).transform(separar_cliente_code).transform(clasificar_tipo_documento)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Lee los parámetros que el job de Databricks pasa a la python_wheel_task."""
    parser = argparse.ArgumentParser(prog="etl", description="Transformación silver de compras")
    parser.add_argument("--catalog", required=True, help="Catálogo de Unity Catalog del entorno")
    parser.add_argument("--schema", required=True, help="Esquema dentro del catálogo")
    parser.add_argument("--source-table", required=True, help="Tabla de compras raw (bronze)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Entry point `etl` del wheel: lee la tabla bronze, aplica transformar_compras y escribe
    el resultado en `{catalog}.{schema}.silver_compras_wheel` (sobrescribe la tabla)."""
    args = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    
    destino = f"{args.catalog}.{args.schema}.silver_compras_wheel"
    df = spark.table(args.source_table)
    transformar_compras(df).write.mode("overwrite").saveAsTable(destino)
    print(f"Escrito {destino} desde {args.source_table}")