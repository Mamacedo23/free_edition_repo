#!/usr/bin/env python3
"""Descarga por HTTP el JSON completo de un Query Profile de Databricks (el mismo que genera
el botón *Download* de la UI), sin automatizar clics.

Uso típico (job diario): dado un --job-id, localiza la ÚLTIMA ejecución terminada de ese job,
busca en system.query.history las consultas que lanzó y guarda un JSON por consulta en un
Volume de Unity Catalog:

    <out-dir>/job_id=<job>/run_id=<run>/query-profile_<statement_id>.json
    <out-dir>/job_id=<job>/run_id=<run>/_manifest.json

Si el job se vuelve a ejecutar sobre la misma run, los perfiles ya descargados se saltan
(salvo --overwrite), así que repetir es barato e idempotente.

Dos fuentes para el perfil (--source):

  rest (por defecto; acepta tokens, apto para jobs):
    GET /api/2.0/sql/history/queries/{id}?include_metrics=true&include_plans=true
    Devuelve los mismos grafos de ejecución que la UI (nodos, aristas, métricas por operador,
    stage_data, photon_explain) en snake_case; se pasan a camelCase y se transforman igual que el
    Download. Autenticación: la del databricks-sdk (identidad del job, perfil del CLI, PAT en
    DATABRICKS_TOKEN...). Diferencias con el Download: NO incluye insights/insightsConfig ni
    planMetadatas/activePlanId, y el bloque "query" tiene los campos de la API REST.
    Los parámetros include_plans/include_metrics no están en la documentación pública.

  graphql (JSON idéntico al Download, solo con cookie de sesión web):
    El botón Download serializa el estado cargado en el navegador
    ({version:"1.3", query, planMetadatas, graphs, activePlanId, insights, insightsConfig}),
    que sale de 4 operaciones GraphQL internas (POST /graphql/<operationName>).
    Autenticación (--auth): cookie (DATABRICKS_SESSION_COOKIE). Verificado el 2026-12-18 que
    /graphql RECHAZA tokens (identidad del job, OAuth del CLI y PAT): redirige al login.

La búsqueda de la última run (Jobs API) y de las consultas (system.query.history) usa APIs
oficiales con el databricks-sdk. Si no se pasa --warehouse-id se usa la SparkSession activa
(disponible dentro de un job de Databricks).

AVISO: /graphql y los parámetros include_plans/include_metrics no están documentados;
pueden cambiar sin aviso.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import requests

try:  # como paquete (wheel / python -m)
    from .dbx_profile_queries import (
        HISTORY_STATEMENT_BY_ID,
        HISTORY_STATEMENT_INSIGHTS,
        HISTORY_STATEMENT_PLAN_BY_ID,
        HISTORY_STATEMENT_PLAN_METADATA,
    )
    from .dbx_profile_transform import build_export
except ImportError:  # ejecutado como script suelto: python download_query_profile.py
    from dbx_profile_queries import (  # type: ignore[no-redef]
        HISTORY_STATEMENT_BY_ID,
        HISTORY_STATEMENT_INSIGHTS,
        HISTORY_STATEMENT_PLAN_BY_ID,
        HISTORY_STATEMENT_PLAN_METADATA,
    )
    from dbx_profile_transform import build_export  # type: ignore[no-redef]

# Sufijo que el frontend concatena al cuerpo antes del SHA-256 (cabecera x-databricks-operation-identifier).
_OPERATION_SALT = "PleaseDontModifyOperationsByHand"

# Margen antes del inicio de la run al filtrar system.query.history (relojes / colas).
_RUN_START_MARGIN_MS = 5 * 60 * 1000


class ProfileError(RuntimeError):
    pass


class AuthError(ProfileError):
    """La credencial no es válida o caducó: no tiene sentido seguir con más consultas."""


# ---------------------------------------------------------------------------------------------
# Cliente GraphQL interno
# ---------------------------------------------------------------------------------------------
class DatabricksUIGraphQL:
    def __init__(self, host: str, workspace_id: str | None, auth_headers: dict[str, str],
                 timeout: float, use_csrf: bool):
        self.base = host.rstrip("/")
        if not self.base.startswith("https://"):
            self.base = "https://" + self.base.removeprefix("http://")
        self.timeout = timeout
        self.s = requests.Session()
        self.s.headers["User-Agent"] = "dbx-query-profile-downloader/1.1"
        if workspace_id:
            self.s.headers["X-Databricks-Org-Id"] = str(workspace_id)
        self.s.headers.update(auth_headers)
        if use_csrf:
            self.s.headers["X-CSRF-Token"] = self._fetch_csrf()

    def _check(self, r: requests.Response, what: str) -> dict:
        if r.is_redirect or r.status_code in (301, 302, 303, 307, 308):
            loc = r.headers.get("Location", "")
            raise AuthError(f"{what}: redirección ({r.status_code}) hacia {loc[:80]!r}; "
                            "la sesión probablemente caducó o la credencial no es válida.")
        if r.status_code in (401, 403):
            raise AuthError(f"{what}: acceso denegado (HTTP {r.status_code}): {r.text[:200]!r}")
        ctype = r.headers.get("Content-Type", "")
        if "json" not in ctype.lower():
            snippet = r.text[:120].replace("\n", " ")
            if "<html" in r.text[:500].lower():
                raise AuthError(f"{what}: devolvió HTML (parece la página de login): {snippet!r}")
            raise ProfileError(f"{what}: respuesta no JSON (HTTP {r.status_code}, "
                               f"{ctype or 'sin Content-Type'}): {snippet!r}")
        try:
            data = r.json()
        except ValueError as e:
            raise ProfileError(f"{what}: JSON inválido: {e}") from e
        if r.status_code >= 400:
            raise ProfileError(f"{what}: HTTP {r.status_code}: {str(data)[:300]}")
        return data

    def _fetch_csrf(self) -> str:
        r = self.s.get(f"{self.base}/ui-flags", headers={"Content-Type": "application/json"},
                       timeout=self.timeout, allow_redirects=False)
        data = self._check(r, "GET /ui-flags")
        tok = data.get("csrf_token")
        if not tok:
            raise AuthError("GET /ui-flags no devolvió csrf_token (¿sesión inválida o falta --workspace-id?).")
        if isinstance(tok, str) and tok.startswith('"'):
            tok = json.loads(tok)  # el valor llega como string JSON entre comillas
        return tok

    def gql(self, operation: str, query: str, variables: dict, payload_key: str) -> dict:
        body = json.dumps({"operationName": operation, "variables": variables, "query": query},
                          separators=(",", ":"), ensure_ascii=False)
        op_id = hashlib.sha256((body + _OPERATION_SALT).encode("utf-8")).hexdigest()
        r = self.s.post(f"{self.base}/graphql/{operation}", data=body.encode("utf-8"),
                        headers={"Content-Type": "application/json", "x-databricks-operation-identifier": op_id},
                        timeout=self.timeout, allow_redirects=False)
        data = self._check(r, f"POST /graphql/{operation}")
        if data.get("errors"):
            raise ProfileError(f"{operation}: errores GraphQL: {[e.get('message') for e in data['errors']]}")
        payload = (data.get("data") or {}).get(payload_key)
        if payload is None:
            raise ProfileError(f"{operation}: respuesta sin data.{payload_key}")
        api_err = payload.get("apiError") if isinstance(payload, dict) else None
        if api_err:
            raise ProfileError(f"{operation}: apiError {api_err.get('code')}: {api_err.get('message')}")
        return payload


def download_profile(api: DatabricksUIGraphQL, query_id: str, query_start_time_ms: int | None = None) -> dict:
    v: dict = {"id": query_id}
    if query_start_time_ms is not None:
        v["queryStartTimeMs"] = query_start_time_ms
    query = api.gql("HistoryStatementById", HISTORY_STATEMENT_BY_ID, v, "lakehouseSqlQuery")

    is_streaming = (query.get("queryMetadata") or {}).get("isStreaming")
    meta_input: dict = {"queryId": query_id, "maxResults": 10,
                        "orderBy": "query_start_time_ms asc" if is_streaming is False else "query_start_time_ms desc"}
    if query_start_time_ms is not None:
        meta_input["queryStartTimeMs"] = str(query_start_time_ms)
    meta = api.gql("HistoryStatementPlanMetadata", HISTORY_STATEMENT_PLAN_METADATA,
                   {"metadataInput": meta_input}, "sqlgatewayHistoryListQueryPlanMetadatas")
    plan_metadatas = meta.get("queryPlanMetadatas") or []
    if meta.get("hasNextPage"):
        print(f"Aviso {query_id}: hay más de 10 planMetadatas; como la UI, solo se exporta la primera página.",
              file=sys.stderr)
    if not plan_metadatas:
        raise ProfileError("La consulta no tiene planes (planMetadatas vacío): no hay perfil que exportar.")
    active = plan_metadatas[0]

    start = query.get("queryStartTimeMs") or active.get("queryStartTimeMs")
    plan_input: dict = {"id": active["id"], "includeRawPlans": False}
    if start:
        plan_input["queryStartTimeMs"] = str(start)  # obligatorio: sin él el API devuelve INVALID_PARAMETER_VALUE
    plan = api.gql("HistoryStatementPlanById", HISTORY_STATEMENT_PLAN_BY_ID,
                   {"input": plan_input, "includeExpressionChildren": True},
                   "sqlgatewayHistoryGetQueryPlan")
    plans = plan.get("plans") or []

    ins_input: dict = {"statementId": query_id}
    if query_start_time_ms is not None:
        ins_input["queryStartTimeMs"] = str(query_start_time_ms)
    ins = api.gql("HistoryStatementInsights", HISTORY_STATEMENT_INSIGHTS, {"input": ins_input},
                  "sqlgatewayHistoryListInsightsInternal")

    return build_export(query, plan_metadatas, plans, active["id"], ins.get("res"), ins.get("configs"))


def _camel(obj):
    """Convierte recursivamente las claves snake_case de la API REST a camelCase (las del GraphQL)."""
    if isinstance(obj, dict):
        return {re.sub(r"_([a-z0-9])", lambda m: m.group(1).upper(), k): _camel(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_camel(x) for x in obj]
    return obj


def download_profile_rest(w, query_id: str) -> dict:
    """Perfil vía API REST de Query History (acepta tokens). Ver docstring del módulo."""
    from databricks.sdk.errors import DatabricksError, PermissionDenied, Unauthenticated

    try:
        d = w.api_client.do("GET", f"/api/2.0/sql/history/queries/{query_id}",
                            query={"include_metrics": "true", "include_plans": "true"})
    except (PermissionDenied, Unauthenticated) as e:
        raise AuthError(f"GET /api/2.0/sql/history/queries: {e}") from e
    except DatabricksError as e:
        raise ProfileError(f"GET /api/2.0/sql/history/queries: {e}") from e
    if not d.get("plans"):
        raise ProfileError(f"La consulta no tiene planes (plans_state={d.get('plans_state')}): "
                           "no hay perfil que exportar.")
    q = _camel(d)
    plans = q.pop("plans")
    for plan in plans:
        for st in plan.get("stageData") or []:
            # GraphQL entrega los escalares ID/Long como texto ("144", "0") y la REST como número.
            # La transformación (portada del frontend) descarta etapas con `!startTimeMs`: con el
            # número 0 se perderían las etapas SKIPPED que la UI sí conserva.
            for k in ("stageId", "startTimeMs", "endTimeMs"):
                if st.get(k) is not None:
                    st[k] = str(st[k])
    return build_export(q, None, plans, None, None, None)


# ---------------------------------------------------------------------------------------------
# APIs oficiales: última run del job y consultas en system.query.history
# ---------------------------------------------------------------------------------------------
@dataclass
class Statement:
    statement_id: str
    start_ms: int | None
    run_id: str | None


@dataclass
class RunInfo:
    run_id: str
    start_ms: int | None
    end_ms: int | None
    result_state: str | None
    url: str | None


def latest_completed_run(w, job_id: str) -> RunInfo | None:
    """Última run TERMINADA del job (la Jobs API devuelve las runs de la más reciente a la más antigua)."""
    run = next(iter(w.jobs.list_runs(job_id=int(job_id), completed_only=True, limit=1)), None)
    if run is None:
        return None
    state = run.state.result_state.value if run.state and run.state.result_state else None
    return RunInfo(run_id=str(run.run_id), start_ms=run.start_time, end_ms=run.end_time,
                   result_state=state, url=run.run_page_url)


def _history_sql(with_run: bool) -> str:
    sql = ("SELECT DISTINCT statement_id, CAST(unix_millis(start_time) AS STRING) AS start_ms, "
           "query_source.job_info.job_run_id AS run_id "
           "FROM system.query.history "
           "WHERE query_source.job_info.job_id = :job_id "
           "AND start_time >= timestamp_millis(:since_ms)")
    if with_run:
        sql += " AND query_source.job_info.job_run_id = :run_id"
    return sql + " ORDER BY start_ms"


def statements_for_job(w, job_id: str, since_ms: int, run_id: str | None,
                       warehouse_id: str | None) -> list[Statement]:
    """statement_ids que lanzó el job (opcionalmente una run concreta) desde since_ms."""
    sql = _history_sql(run_id is not None)
    params: dict[str, object] = {"job_id": str(job_id), "since_ms": int(since_ms)}
    if run_id is not None:
        params["run_id"] = str(run_id)
    rows = _run_sql_warehouse(w, sql, params, warehouse_id) if warehouse_id else _run_sql_spark(sql, params)
    return [Statement(r[0], int(r[1]) if r[1] is not None else None, r[2]) for r in rows]


def _run_sql_spark(sql: str, params: dict) -> list[tuple]:
    try:
        from pyspark.sql import SparkSession
    except ImportError as e:
        raise ProfileError("Sin --warehouse-id hace falta una SparkSession (ejecutar dentro de Databricks).") from e
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    return [tuple(r) for r in spark.sql(sql, args=params).collect()]


def _run_sql_warehouse(w, sql: str, params: dict, warehouse_id: str) -> list[tuple]:
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    items = [StatementParameterListItem(name=k, value=str(v), type="BIGINT" if isinstance(v, int) else None)
             for k, v in params.items()]
    resp = w.statement_execution.execute_statement(statement=sql, warehouse_id=warehouse_id,
                                                   parameters=items, wait_timeout="50s")
    deadline = time.monotonic() + 600
    while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            raise ProfileError("La consulta a system.query.history no terminó en 10 minutos.")
        time.sleep(5)
        resp = w.statement_execution.get_statement(resp.statement_id)
    state = resp.status.state.value if resp.status and resp.status.state else "?"
    if state != "SUCCEEDED":
        raise ProfileError(f"Consulta a system.query.history terminó en {state}: {resp.status.error}")
    rows = list(resp.result.data_array or []) if resp.result else []
    chunk = resp.result.next_chunk_index if resp.result else None
    while chunk is not None:
        part = w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
        rows.extend(part.data_array or [])
        chunk = part.next_chunk_index
    return [tuple(r) for r in rows]


# ---------------------------------------------------------------------------------------------
# Autenticación
# ---------------------------------------------------------------------------------------------
def build_auth(auth: str, token_secret: str | None, get_w) -> tuple[dict[str, str], bool]:
    """Devuelve (cabeceras de autenticación, ¿hace falta CSRF?)."""
    if auth == "cookie":
        cookie = os.environ.get("DATABRICKS_SESSION_COOKIE")
        if not cookie:
            raise AuthError("Falta la variable de entorno DATABRICKS_SESSION_COOKIE.")
        return {"Cookie": cookie.strip()}, True
    if auth == "bearer":
        if token_secret:
            scope, _, key = token_secret.partition("/")
            if not key:
                raise ProfileError("--token-secret debe tener el formato scope/key.")
            raw = get_w().secrets.get_secret(scope=scope, key=key).value
            token = base64.b64decode(raw).decode("utf-8")
        else:
            token = os.environ.get("DATABRICKS_TOKEN", "")
        if not token.strip():
            raise AuthError("Falta el token: usa --token-secret scope/key o la variable DATABRICKS_TOKEN.")
        return {"Authorization": f"Bearer {token.strip()}"}, False
    if auth == "sdk":
        headers = get_w().config.authenticate()
        if not headers:
            raise AuthError("El databricks-sdk no devolvió cabeceras de autenticación.")
        return dict(headers), False
    raise ProfileError(f"Modo de autenticación desconocido: {auth}")


# ---------------------------------------------------------------------------------------------
# Salida
# ---------------------------------------------------------------------------------------------
def save_profile(profile: dict, out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    # Mismo formato que JSON.stringify del navegador (sin espacios).
    tmp.write_text(json.dumps(profile, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(out)  # así un fallo a medias no deja un JSON truncado que luego se "salte"
    g = profile["graphs"]
    print(f"OK {out}  ejecuciones={len(g)}  nodos={sum(len(x['nodes']) for x in g)}  "
          f"aristas={sum(len(x['edges']) for x in g)}")


def run_dir(out_dir: Path, job_id: str, run_id: str | None) -> Path:
    return out_dir / f"job_id={job_id}" / f"run_id={run_id or 'desconocida'}"


@dataclass
class Batch:
    folder: Path
    statements: list[Statement]
    manifest: dict = field(default_factory=dict)


def _iso(ms: int | None) -> str | None:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat() if ms else None


def _parse_since_ms(since: str) -> int:
    dt = datetime.fromisoformat(since.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


# ---------------------------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(prog="query_profiles", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", help="p. ej. https://dbc-xxxx.cloud.databricks.com (por defecto, el del SDK)")
    ap.add_argument("--workspace-id", help="Workspace/org id (cabecera X-Databricks-Org-Id). Por defecto, el del SDK.")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--query-id", help="Un statement/query id")
    src.add_argument("--query-ids-file", help="Archivo con un query id por línea")
    src.add_argument("--job-id", help="Job cuyos perfiles se descargan (por defecto, su última run terminada)")
    ap.add_argument("--job-run-id", help="Con --job-id: una run concreta en lugar de la última")
    ap.add_argument("--since", help="Con --job-id: todas las runs con consultas desde este timestamp ISO (UTC)")
    ap.add_argument("--warehouse-id", help="Con --job-id: SQL warehouse para system.query.history "
                                           "(si se omite, usa la SparkSession activa)")
    ap.add_argument("--out", help="Con --query-id: ruta del JSON. Si no, se usa --out-dir.")
    ap.add_argument("--out-dir", default=".", help="Carpeta de salida; en un job, un Volume: /Volumes/cat/esq/vol")
    ap.add_argument("--overwrite", action="store_true", help="Vuelve a descargar perfiles que ya existen")
    ap.add_argument("--source", choices=["rest", "graphql"], default="rest",
                    help="rest: API REST con la auth del SDK (jobs). graphql: JSON idéntico al Download, solo cookie")
    ap.add_argument("--auth", choices=["cookie", "sdk", "bearer"], default="cookie",
                    help="Solo con --source graphql: autenticación de los endpoints GraphQL internos")
    ap.add_argument("--token-secret", help="Con --source graphql --auth bearer: secret con el PAT, formato scope/key")
    ap.add_argument("--timeout", type=float, default=60.0)
    ap.add_argument("--query-start-time-ms", type=int, help="Opcional, solo con --query-id.")
    a = ap.parse_args(argv)
    if a.job_id is not None and not a.job_id.strip().isdigit():
        ap.error(f"--job-id debe ser un número (recibido {a.job_id!r}); "
                 "¿se lanzó el job sin el parámetro job_id?")
    if a.job_run_id and a.since:
        ap.error("--job-run-id y --since son excluyentes")
    if (a.job_run_id or a.since) and not a.job_id:
        ap.error("--job-run-id y --since requieren --job-id")
    return a


def _plan_batches(a: argparse.Namespace, get_w) -> list[Batch]:
    out_dir = Path(a.out_dir)
    if a.query_id:
        return [Batch(out_dir, [Statement(a.query_id, a.query_start_time_ms, None)])]
    if a.query_ids_file:
        ids = [line.strip() for line in Path(a.query_ids_file).read_text().splitlines() if line.strip()]
        return [Batch(out_dir, [Statement(i, None, None) for i in ids])]

    w = get_w()
    if a.since:
        stmts = statements_for_job(w, a.job_id, _parse_since_ms(a.since), None, a.warehouse_id)
        print(f"Job {a.job_id}: {len(stmts)} consultas desde {a.since}")
        by_run: dict[str | None, list[Statement]] = {}
        for s in stmts:
            by_run.setdefault(s.run_id, []).append(s)
        return [Batch(run_dir(out_dir, a.job_id, r), ss, {"job_id": a.job_id, "run_id": r})
                for r, ss in by_run.items()]

    if a.job_run_id:
        r = w.jobs.get_run(int(a.job_run_id))
        run = RunInfo(str(r.run_id), r.start_time, r.end_time,
                      r.state.result_state.value if r.state and r.state.result_state else None, r.run_page_url)
    else:
        run = latest_completed_run(w, a.job_id)
        if run is None:
            print(f"Job {a.job_id}: no tiene runs terminadas; nada que descargar.")
            return []
    since_ms = (run.start_ms or 0) - _RUN_START_MARGIN_MS
    stmts = statements_for_job(w, a.job_id, since_ms, run.run_id, a.warehouse_id)
    print(f"Job {a.job_id}, run {run.run_id} ({run.result_state}, inicio {_iso(run.start_ms)}): "
          f"{len(stmts)} consultas en system.query.history")
    if not stmts:
        print("Aviso: 0 consultas. Causas posibles: el job corre en cómputo clásico (system.query.history solo "
              "registra SQL warehouses y serverless), la run no lanzó SQL, o las system tables aún no reflejan "
              "la run (latencia).", file=sys.stderr)
    manifest = {"job_id": a.job_id, "run_id": run.run_id, "run_result_state": run.result_state,
                "run_start": _iso(run.start_ms), "run_end": _iso(run.end_ms), "run_url": run.url}
    return [Batch(run_dir(out_dir, a.job_id, run.run_id), stmts, manifest)]


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    _w = []

    def get_w():
        if not _w:
            from databricks.sdk import WorkspaceClient
            _w.append(WorkspaceClient(host=a.host) if (a.host and a.source == "rest") else WorkspaceClient())
        return _w[0]

    try:
        batches = _plan_batches(a, get_w)
        pending = [(b, s) for b in batches for s in b.statements]
        fetch = None
        if pending and a.source == "rest":
            w = get_w()

            def fetch(s: Statement) -> dict:
                return download_profile_rest(w, s.statement_id)
        elif pending:
            host = a.host or get_w().config.host
            ws_id = a.workspace_id or (str(get_w().get_workspace_id()) if not a.host else None)
            headers, use_csrf = build_auth(a.auth, a.token_secret, get_w)
            api = DatabricksUIGraphQL(host, ws_id, headers, a.timeout, use_csrf)

            def fetch(s: Statement) -> dict:
                return download_profile(api, s.statement_id, s.start_ms)
    except AuthError as e:
        print(f"ERROR de autenticación: {e}", file=sys.stderr)
        return 2
    except (ProfileError, OSError, requests.RequestException) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    ok = skipped = failures = 0
    for b in batches:
        results = []
        for s in b.statements:
            out = Path(a.out) if (a.query_id and a.out) else b.folder / f"query-profile_{s.statement_id}.json"
            entry = {"statement_id": s.statement_id, "start": _iso(s.start_ms), "file": str(out)}
            if out.exists() and not a.overwrite:
                skipped += 1
                entry["status"] = "skipped"
                results.append(entry)
                continue
            try:
                save_profile(fetch(s), out)
                ok += 1
                entry["status"] = "ok"
            except AuthError as e:
                print(f"ERROR de autenticación ({s.statement_id}): {e}\nAbortando.", file=sys.stderr)
                return 2
            except (ProfileError, requests.RequestException, OSError) as e:
                failures += 1
                entry.update(status="error", error=str(e)[:500])
                print(f"ERROR {s.statement_id}: {e}", file=sys.stderr)
            results.append(entry)
        if b.manifest:
            b.folder.mkdir(parents=True, exist_ok=True)
            b.manifest.update(generated_at=datetime.now(timezone.utc).isoformat(), source=a.source,
                              profiles=results)
            (b.folder / "_manifest.json").write_text(json.dumps(b.manifest, ensure_ascii=False, indent=2),
                                                     encoding="utf-8")

    print(f"Terminado: {ok} descargados, {skipped} ya existían, {failures} con error.")
    return 0 if failures == 0 else 1


def cli() -> None:
    """Entry point del wheel. En serverless la python_wheel_task corre dentro de IPython, que trata
    CUALQUIER SystemExit como fallo (incluso sys.exit(0)); por eso solo se sale explícitamente con error."""
    rc = main()
    if rc:
        sys.exit(rc)


if __name__ == "__main__":
    cli()
