"""Configuración de pytest: SparkSession local y carga de datos de prueba desde fixtures/.

Los tests corren con PySpark local (grupo `dev` de uv), sin conectarse a Databricks.
Así el CI no necesita credenciales y no consume cuota del workspace.
"""

import csv
import json
import os
import pathlib
import sys

import pytest
from pyspark.sql import DataFrame, SparkSession

FIXTURES_DIR = pathlib.Path(__file__).parent.parent / "fixtures"

# Los workers de Spark deben usar el mismo Python que pytest (el del .venv).
# En Windows, si no se fija, Spark puede lanzar otro intérprete y los workers se caen
# con "java.net.SocketException: Connection reset". En Linux (CI) no cambia nada.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("PYARROW_IGNORE_TIMEZONE", "1")  # evita warning de Arrow en UTC


@pytest.fixture(scope="session")
def spark():
    """SparkSession local compartida por todos los tests de la ejecución.

    scope="session": Spark tarda unos segundos en arrancar, así que se crea una sola vez.
    """
    session = (
        SparkSession.builder.master("local[2]")
        .appName("bundle_fe-tests")
        # Menos particiones de shuffle: con datos pequeños, el valor por defecto (200) solo añade lentitud.
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def load_fixture(spark: SparkSession):
    """Devuelve una función que carga un JSON o CSV de fixtures/ como DataFrame.

    Ejemplo:
        def test_algo(load_fixture):
            df = load_fixture("compras.csv")
            assert df.count() >= 1

    Nota: en los CSV todas las columnas llegan como string; castea en el test si lo necesitas.
    """

    def _loader(filename: str) -> DataFrame:
        path = FIXTURES_DIR / filename
        suffix = path.suffix.lower()
        if suffix == ".json":
            rows = json.loads(path.read_text(encoding="utf-8"))
            return spark.createDataFrame(rows)
        if suffix == ".csv":
            with path.open(newline="", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            return spark.createDataFrame(rows)
        raise ValueError(f"Tipo de fixture no soportado: {filename}")

    return _loader
