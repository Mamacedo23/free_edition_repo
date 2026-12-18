"""Tests del contrato entre el job de Databricks y el wheel.

La python_wheel_task pasa los `parameters` del YAML como argumentos de línea de comandos.
Estos tests fijan qué argumentos acepta main() y cómo se llaman los atributos que usa.
No necesitan Spark.
"""

import pytest

from bundle_fe.etl import parse_args

ARGS_COMPLETOS = [
    "--catalog",
    "workspace",
    "--schema",
    "linio",
    "--source-table",
    "workspace.linio.bronze_compras",
]


def test_parse_args_lee_los_tres_parametros():
    """Los tres parámetros llegan con su valor; --source-table se lee como `source_table`."""
    args = parse_args(ARGS_COMPLETOS)
    assert args.catalog == "workspace"
    assert args.schema == "linio"
    assert args.source_table == "workspace.linio.bronze_compras"


@pytest.mark.parametrize("faltante", ["--catalog", "--schema", "--source-table"])
def test_parse_args_falla_si_falta_un_parametro(faltante):
    """Si el YAML del job olvida un parámetro, el job falla al arrancar, antes de tocar tablas."""
    i = ARGS_COMPLETOS.index(faltante)
    argv = ARGS_COMPLETOS[:i] + ARGS_COMPLETOS[i + 2 :]
    with pytest.raises(SystemExit):
        parse_args(argv)


def test_parse_args_rechaza_parametros_desconocidos():
    """Un parámetro mal escrito en el YAML (p. ej. --source_table) debe fallar, no ignorarse."""
    with pytest.raises(SystemExit):
        parse_args([*ARGS_COMPLETOS, "--source_table", "x"])
