"""Tests del descargador de Query Profiles: sin red ni Databricks (todo se sustituye por fakes)."""

import json
from types import SimpleNamespace

import pytest

from propuesta_finops import download_query_profile as dqp


class FakeJobs:
    def __init__(self, runs):
        self.runs = runs
        self.calls = []

    def list_runs(self, **kw):
        self.calls.append(kw)
        return iter(self.runs)


def _run(run_id, start, result="SUCCESS"):
    return SimpleNamespace(run_id=run_id, start_time=start, end_time=start + 1000, run_page_url=f"u/{run_id}",
                           state=SimpleNamespace(result_state=SimpleNamespace(value=result)))


class FakeW:
    def __init__(self, runs):
        self.jobs = FakeJobs(runs)
        self.config = SimpleNamespace(host="https://dbc-test.cloud.databricks.com")

    def get_workspace_id(self):
        return 123


def test_latest_completed_run_pide_solo_runs_terminadas_y_toma_la_primera():
    w = FakeW([_run(9, 2_000_000), _run(8, 1_000_000)])
    run = dqp.latest_completed_run(w, "42")
    assert run.run_id == "9" and run.result_state == "SUCCESS"
    assert w.jobs.calls[0] == {"job_id": 42, "completed_only": True, "limit": 1}


def test_latest_completed_run_sin_runs_devuelve_none():
    assert dqp.latest_completed_run(FakeW([]), "42") is None


@pytest.mark.parametrize("argv", [
    ["--job-id", ""],                                  # variable del bundle sin fijar
    ["--job-id", "1", "--job-run-id", "2", "--since", "2026-01-01"],
    ["--query-id", "q", "--since", "2026-01-01"],
])
def test_parse_args_rechaza_combinaciones_invalidas(argv):
    with pytest.raises(SystemExit):
        dqp.parse_args(argv)


@pytest.fixture()
def entorno(monkeypatch):
    """Sustituye SDK, system.query.history, auth y GraphQL; devuelve las descargas hechas."""
    w = FakeW([_run(9, 5_000_000_000)])
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda: w)
    consultas = {}

    def fake_statements(_w, job_id, since_ms, run_id, warehouse_id):
        consultas.update(job_id=job_id, since_ms=since_ms, run_id=run_id, warehouse_id=warehouse_id)
        return [dqp.Statement("s1", 5_000_000_100, run_id), dqp.Statement("s2", 5_000_000_200, run_id)]

    descargas = []

    def fake_download(_w, qid):
        descargas.append((qid, None))
        if qid == "s2" and len(descargas) <= 2:
            raise dqp.ProfileError("sin planes")
        return {"graphs": [{"nodes": [1], "edges": []}]}

    monkeypatch.setattr(dqp, "statements_for_job", fake_statements)
    monkeypatch.setattr(dqp, "download_profile_rest", fake_download)
    return SimpleNamespace(consultas=consultas, descargas=descargas)


def test_job_id_descarga_la_ultima_run_en_carpeta_por_run(entorno, tmp_path):
    rc = dqp.main(["--job-id", "42", "--out-dir", str(tmp_path)])

    assert rc == 1  # s2 falló: el job debe quedar en error
    assert entorno.consultas["run_id"] == "9"
    assert entorno.consultas["since_ms"] == 5_000_000_000 - dqp._RUN_START_MARGIN_MS
    carpeta = tmp_path / "job_id=42" / "run_id=9"
    assert (carpeta / "query-profile_s1.json").exists()
    assert not (carpeta / "query-profile_s2.json").exists()
    manifest = json.loads((carpeta / "_manifest.json").read_text(encoding="utf-8"))
    assert [p["status"] for p in manifest["profiles"]] == ["ok", "error"]
    assert manifest["run_result_state"] == "SUCCESS"


def test_segunda_ejecucion_salta_lo_ya_descargado(entorno, tmp_path):
    dqp.main(["--job-id", "42", "--out-dir", str(tmp_path)])
    rc = dqp.main(["--job-id", "42", "--out-dir", str(tmp_path)])

    assert rc == 0
    assert [q for q, _ in entorno.descargas] == ["s1", "s2", "s2"]  # s1 no se vuelve a pedir
    manifest = json.loads((tmp_path / "job_id=42" / "run_id=9" / "_manifest.json").read_text(encoding="utf-8"))
    assert [p["status"] for p in manifest["profiles"]] == ["skipped", "ok"]


def test_error_de_autenticacion_aborta_con_codigo_2(entorno, monkeypatch, tmp_path):
    def falla(*_a):
        raise dqp.AuthError("caducó")

    monkeypatch.setattr(dqp, "download_profile_rest", falla)
    assert dqp.main(["--job-id", "42", "--out-dir", str(tmp_path)]) == 2
    assert len(entorno.descargas) == 0


def test_download_profile_rest_convierte_a_formato_download():
    """La respuesta snake_case de la API REST acaba con la misma forma que el JSON del Download."""
    respuesta = {
        "query_id": "q1", "status": "FINISHED", "metrics": {"total_time_ms": 10},
        "plans": [{"execution_id": "7", "time_submitted_ms": "100",
                   "nodes": [{"id": "1", "name": "Scan", "key_metrics": {"rows_num": "5"},
                              "metrics": [{"label": "rows", "key": "NUMBER_OUTPUT_ROWS",
                                           "metric_type": "SUM_METRIC", "value": "5"}]}],
                   "edges": [{"from_id": "1", "to_id": "2"}]}],
    }
    llamadas = []

    class Api:
        def do(self, method, path, query=None):
            llamadas.append((method, path, query))
            return respuesta

    perfil = dqp.download_profile_rest(SimpleNamespace(api_client=Api()), "q1")

    assert llamadas == [("GET", "/api/2.0/sql/history/queries/q1",
                         {"include_metrics": "true", "include_plans": "true"})]
    assert perfil["version"] == "1.3"
    assert perfil["query"]["queryId"] == "q1" and perfil["query"]["metrics"] == {"totalTimeMs": 10}
    assert "plans" not in perfil["query"]
    g = perfil["graphs"][0]
    assert g["edges"] == [{"fromId": "1", "toId": "2"}]
    assert g["timeSubmittedMs"] == 100
    assert g["nodes"][0]["keyMetrics"] == {"rowsNum": 5}
    assert g["nodes"][0]["metrics"][0]["metricType"] == "SUM_METRIC"


def test_download_profile_rest_conserva_etapas_skipped():
    """La REST da start_time_ms=0 numérico en etapas SKIPPED; la UI (GraphQL, "0") las conserva."""
    etapa = {"stage_id": 144, "start_time_ms": 0, "end_time_ms": 0, "status": "SKIPPED", "num_tasks": 1}

    class Api:
        def do(self, *a, **k):
            return {"query_id": "q1", "plans": [{"execution_id": "7", "nodes": [], "stage_data": [etapa]}]}

    st = dqp.download_profile_rest(SimpleNamespace(api_client=Api()), "q1")["graphs"][0]["stageData"]
    assert st == [{"stageId": "144", "startTimeMs": 0, "endTimeMs": 0, "keyMetrics": {}, "status": "SKIPPED",
                   "numTasks": 1}]


def test_cli_no_lanza_systemexit_si_todo_va_bien(monkeypatch):
    """En serverless (IPython) hasta SystemExit(0) marca la tarea como fallida."""
    monkeypatch.setattr(dqp, "main", lambda: 0)
    dqp.cli()  # no debe lanzar


def test_cli_sale_con_el_codigo_de_error(monkeypatch):
    monkeypatch.setattr(dqp, "main", lambda: 2)
    with pytest.raises(SystemExit) as e:
        dqp.cli()
    assert e.value.code == 2


def test_download_profile_rest_sin_planes_es_error():
    class Api:
        def do(self, *a, **k):
            return {"query_id": "q1", "plans_state": "EMPTY"}

    with pytest.raises(dqp.ProfileError, match="no tiene planes"):
        dqp.download_profile_rest(SimpleNamespace(api_client=Api()), "q1")
