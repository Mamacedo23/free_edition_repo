"""Transformación de las respuestas GraphQL al JSON del botón *Download* del Query Profile.

Port en Python de la lógica del frontend de Databricks observada el 2026-12-17
(módulos Q9cB: función 'p' y sus helpers; tHoT: 'aB'; xEAW: 'Wz').
No hace red: recibe las respuestas crudas y devuelve el dict exportable.
"""
from __future__ import annotations

import math
import re
from typing import Any

UNDEF = object()  # equivalente a 'undefined' en JS: la clave se omite al serializar

# Enumeraciones del frontend (mapas identidad; un valor desconocido -> undefined)
_MISSING_REASONS = {
    "COMMAND", "COMMAND_RESULT", "DBFS_DOWNLOAD_FAILURE_UNSPECIFIED", "DBFS_PERMANENT_STORAGE_EXCEPTION",
    "DELTA_METADATA", "DURATION_TOO_SMALL", "EXECUTED_PLAN_FAILED", "EXECUTION_GRAPH_BUILD_FAILURE",
    "OPTIMIZATION_DELTA", "QUERY_PLAN_ERROR_UNKNOWN", "QUERY_PLAN_MISSING_REASON_UNSPECIFIED",
    "RAW_QUERY_PLAN_TRUNCATED", "REYDEN_BACKPRESSURE", "REYDEN_PLAN_RECEIVE_TIMEOUT", "SIZE_TOO_LARGE",
    "SQL_EXECUTION_LIMIT_REACHED", "STORAGE_UPLOAD_FAILED",
}
_METRIC_KEYS = {"CUMULATIVE_TIME", "DURATION", "EXCLUSIVE_TIME", "NUMBER_OUTPUT_ROWS",
                "PEAK_MEMORY_USAGE", "SCAN_TIME", "UNKNOWN_KEY"}
_METRIC_TYPES = {"AVERAGE_METRIC", "SIZE_METRIC_BYTES", "SUM_METRIC", "TIMING_METRIC_MS",
                 "TIMING_METRIC_NS", "UNKNOWN_TYPE"}
_STAGE_STATUS = {"ACTIVE", "CANCELLED", "COMPLETE", "FAILED", "PENDING", "SKIPPED", "UNDEFINED"}

_INT_PREFIX = re.compile(r"^\s*([+-]?\d+)")


def _obj(*pairs: tuple[str, Any]) -> dict:
    """Construye un dict en el orden de inserción de JS omitiendo valores UNDEF."""
    return {k: v for k, v in pairs if v is not UNDEF}


def _get(d: dict | None, key: str) -> Any:
    """Acceso tipo 'e.key': campo ausente -> UNDEF."""
    if d is None:
        return UNDEF
    return d.get(key, UNDEF)


def _g(v: Any) -> Any:  # null -> undefined
    return UNDEF if v is None else v


def _js_parse_int(v: Any) -> Any:
    """parseInt de JS; devuelve None si es NaN."""
    if v is UNDEF or v is None:
        return None
    if isinstance(v, bool):
        return None
    if isinstance(v, float):
        if math.isnan(v):
            return None
        s = repr(v)
    else:
        s = str(v)
    m = _INT_PREFIX.match(s)
    return int(m.group(1)) if m else None


def _h(v: Any) -> Any:  # null/NaN -> undefined, si no parseInt
    if v is None or v is UNDEF:
        return UNDEF
    n = _js_parse_int(v)
    return UNDEF if n is None else n


def _nn(v: Any) -> Any:  # 'x ?? void 0'
    return UNDEF if v is None or v is UNDEF else v


def _missing_reason(e: Any) -> Any:
    if not e:
        return UNDEF
    return e if e in _MISSING_REASONS else UNDEF


def _metric_key(e: Any) -> Any:
    if e is None:
        return "UNKNOWN_KEY"
    return e if e in _METRIC_KEYS else UNDEF


def _metric_type(e: Any) -> Any:
    if e is None:
        return "UNKNOWN_TYPE"
    return e if e in _METRIC_TYPES else UNDEF


def _stage_status(e: Any) -> str:
    if e and isinstance(e, str) and e.upper() in _STAGE_STATUS:
        return e.upper()
    return "UNDEFINED"


def _expr_sqls(exprs: Any) -> list:
    out: list = []
    for e in exprs or []:
        if e.get("sql"):
            out.append(e["sql"])
        out.extend(_expr_sqls(e.get("children")))
    return out


def _node(e: dict) -> Any:
    if not e.get("id") or not e.get("name"):
        return UNDEF
    meta = e.get("metaData")
    metadata: Any = UNDEF
    if meta is not None:
        metadata = []
        for m in meta:
            if m.get("key") is None and "key" in m:
                continue
            mv = _g(_get(m, "metaValues"))
            if mv is not UNDEF:
                meta_values = [_obj(("value", _g(_get(x, "value"))), ("insightIds", _g(_get(x, "insightIds")))) for x in mv]
            else:
                vals = m.get("values")
                meta_values = UNDEF if vals is None else [{"value": x} for x in vals]
            metadata.append(_obj(
                ("key", _get(m, "key")), ("label", _g(_get(m, "label"))), ("value", _g(_get(m, "value"))),
                ("values", _g(_get(m, "values"))), ("hidden", _g(_get(m, "hidden"))),
                ("insightIds", _g(_get(m, "insightIds"))), ("metaValues", meta_values),
            ))
    mets = e.get("metrics")
    metrics: Any = UNDEF
    if mets is not None:
        metrics = [
            _obj(("label", _get(x, "label")), ("key", _metric_key(x.get("key"))),
                 ("metricType", _metric_type(x.get("metricType"))), ("value", _h(_get(x, "value"))),
                 ("hidden", _g(_get(x, "hidden"))), ("insightTypes", _g(_get(x, "insightTypes"))))
            for x in mets
            if not ("label" in x and x["label"] is None) and not ("key" in x and x["key"] is None)
        ]
    km = e.get("keyMetrics")
    key_metrics = UNDEF if not km else _obj(
        ("rowsNum", _h(_get(km, "rowsNum"))), ("durationMs", _h(_get(km, "durationMs"))),
        ("peakMemoryBytes", _h(_get(km, "peakMemoryBytes"))))
    ext = e.get("externalDataSourceData")
    ext_out = UNDEF if not ext else _obj(
        ("externalSqlQueryText", _g(_get(ext, "externalSqlQueryText"))),
        ("externalSqlQueryTextIsTruncated", _g(_get(ext, "externalSqlQueryTextIsTruncated"))),
        ("externalSqlQueryUntruncatedTextLength", _g(_get(ext, "externalSqlQueryUntruncatedTextLength"))))
    return _obj(
        ("id", e["id"]), ("name", e["name"]), ("tag", _g(_get(e, "tag"))), ("metadata", metadata),
        ("metrics", metrics), ("hidden", _g(_get(e, "hidden"))), ("collapsed", _g(_get(e, "collapsed"))),
        ("keyMetrics", key_metrics), ("stageLinks", _g(_get(e, "stageLinks"))),
        ("subgraphParent", _g(_get(e, "subgraphParent"))), ("externalDataSourceData", ext_out),
        ("insightIds", _g(_get(e, "insightIds"))), ("operatorIds", _g(_get(e, "operatorIds"))),
        ("matchKey", _g(_get(e, "matchKey"))), ("expressionSqls", _expr_sqls(e.get("expressions"))),
    )


def _stage(e: dict) -> Any:
    if not e.get("stageId") or not e.get("startTimeMs") or not e.get("endTimeMs"):
        return UNDEF
    km = e.get("keyMetrics") or {}

    def hh(k: str) -> Any:
        return _h(e.get(k))

    return _obj(
        ("stageId", e["stageId"]), ("startTimeMs", _js_parse_int(e["startTimeMs"])),
        ("endTimeMs", _js_parse_int(e["endTimeMs"])),
        ("keyMetrics", _obj(("rowsNum", _h(km.get("rowsNum"))), ("durationMs", _h(km.get("durationMs"))),
                            ("peakMemoryBytes", _h(km.get("peakMemoryBytes"))))),
        ("status", _stage_status(e.get("status"))),
        ("attemptId", _g(_get(e, "attemptId"))), ("numTasks", _g(_get(e, "numTasks"))),
        ("numActiveTasks", _g(_get(e, "numActiveTasks"))), ("numCompleteTasks", _g(_get(e, "numCompleteTasks"))),
        ("numFailedTasks", _g(_get(e, "numFailedTasks"))), ("numKilledTasks", _g(_get(e, "numKilledTasks"))),
        ("numCompletedIndices", _g(_get(e, "numCompletedIndices"))), ("submissionTime", hh("submissionTime")),
        ("firstTaskLaunchedTime", hh("firstTaskLaunchedTime")), ("completionTime", hh("completionTime")),
        ("failureReason", _g(_get(e, "failureReason"))), ("name", _g(_get(e, "name"))),
        ("description", _g(_get(e, "description"))), ("details", _g(_get(e, "details"))),
        ("schedulingPool", _g(_get(e, "schedulingPool"))), ("wastedTimeMs", hh("wastedTimeMs")),
        ("lostTaskTimeMs", hh("lostTaskTimeMs")), ("executorRunTimeMs", hh("executorRunTimeMs")),
        ("diskBytesSpilled", hh("diskBytesSpilled")), ("remoteBytesRead", hh("remoteBytesRead")),
    )


def _photon(e: dict) -> dict:
    params = e.get("params")
    return _obj(
        ("sparkPlanId", _g(_get(e, "sparkPlanId"))), ("exprId", _g(_get(e, "exprId"))),
        ("reason", _g(_get(e, "reason"))),
        ("params", UNDEF if params is None else [
            _obj(("paramName", _g(_get(p, "paramName"))), ("paramValue", _g(_get(p, "paramValue")))) for p in params]),
    )


def transform_graph(e: dict) -> dict:
    """Equivalente a la función 'p' del frontend (un elemento de 'plans')."""
    nodes = [n for n in (_node(x) for x in (e.get("nodes") or [])) if n is not UNDEF]
    edges = [{"fromId": x["fromId"], "toId": x["toId"]} for x in (e.get("edges") or [])
             if x.get("fromId") is not None and x.get("toId") is not None]
    sd = e.get("stageData")
    stage_data = UNDEF if sd is None else [s for s in (_stage(x) for x in sd) if s is not UNDEF]
    pe = e.get("photonExplain")
    photon = UNDEF if pe is None else [_photon(x) for x in pe]
    return _obj(
        ("nodes", nodes), ("edges", edges), ("stageData", stage_data),
        ("errorMessage", _g(_get(e, "errorMessage"))), ("missingReason", _missing_reason(e.get("missingReason"))),
        ("qualifiers", _nn(_get(e, "qualifiers"))), ("executionId", _g(_get(e, "executionId"))),
        ("parentExecutionId", _g(_get(e, "parentExecutionId"))), ("sparkUiUrl", _g(_get(e, "sparkUiUrl"))),
        ("timeSubmittedMs", _h(_get(e, "timeSubmittedMs"))), ("timeCompletedMs", _h(_get(e, "timeCompletedMs"))),
        ("photonExplain", photon),
    )


def build_export(query: dict, plan_metadatas: list, plans: list, active_plan_id: str | None,
                 insights: Any, insights_config: Any) -> dict:
    """Equivalente a 'aB' (tHoT): el objeto que el botón Download serializa con JSON.stringify."""
    graphs = [transform_graph(p) for p in plans or []]
    return _obj(
        ("version", "1.3"), ("query", query), ("planMetadatas", _nn(plan_metadatas)), ("graphs", graphs),
        ("activePlanId", _nn(active_plan_id)), ("insights", _nn(insights)), ("insightsConfig", _nn(insights_config)),
    )
