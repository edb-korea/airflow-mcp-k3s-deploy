"""Airflow 3 (REST API v2) replacements for mcp-server-apache-airflow tools that break on v2.

mcp-server-apache-airflow 0.2.x calls Airflow through apache-airflow-client 2.x (API v1 models).
Most read tools still work against /api/v2, but several do not, because v2 changed:

* paths:   /health -> /monitor/health, datasets -> assets (addressed by asset_id, not uri),
           /dagSources/{file_token} -> /dagSources/{dag_id}
* bodies:  POST dagRuns needs logical_date (may be null); PATCH variables / connections / pools
           need the key / connection_id / pool in the body; connections/test needs connection_id
* methods: dag run note and state are one PATCH; DELETE returns 204 (the v1 client crashes on None)
* models:  v1 models drop or reject new fields (providers, file_token ...)

`patch(get_functions)` swaps those tools for small httpx implementations that call v2 directly.
Tool names stay the same, so MCP clients see the same 68 tools. Arguments are kept where
possible; changed ones are noted in the tool description.
"""

import json
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import quote

import httpx
import mcp.types as types

from src.airflow import airflow_client

TIMEOUT = httpx.Timeout(60.0)


def _base() -> str:
    return airflow_client.configuration.host.rstrip("/")


def _headers() -> Dict[str, str]:
    return {
        "Authorization": airflow_client.api_client.default_headers.get("Authorization", ""),
        "Accept": "application/json",
    }


def _q(value: str) -> str:
    return quote(str(value), safe="")


def _clean(d: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}


async def _call(method: str, path: str, params: Optional[Dict] = None, body: Any = None) -> Any:
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        r = await client.request(
            method, f"{_base()}{path}", params=_clean(params or {}), json=body, headers=_headers()
        )
    if r.status_code >= 400:
        raise RuntimeError(f"Airflow API {method} {path} -> HTTP {r.status_code}: {r.text[:1000]}")
    if r.status_code == 204 or not r.content:
        return {"status": "ok", "http_status": r.status_code}
    try:
        return r.json()
    except ValueError:
        return r.text


def _out(data: Any) -> List[types.TextContent]:
    text = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, default=str, indent=1)
    return [types.TextContent(type="text", text=text)]


def _mask(fields: Dict[str, Any]) -> Optional[List[str]]:
    return [k for k, v in fields.items() if v is not None] or None


async def _asset_id(uri: str) -> int:
    data = await _call("GET", "/assets", {"uri_pattern": uri, "limit": 100})
    for asset in data.get("assets", []):
        if asset.get("uri") == uri:
            return asset["id"]
    raise RuntimeError(f"no asset (dataset) with uri '{uri}'")


async def _file_token(dag_id: str) -> str:
    return (await _call("GET", f"/dags/{_q(dag_id)}"))["file_token"]


# ---------------------------------------------------------------- monitoring / providers / stats
async def get_health():
    return _out(await _call("GET", "/monitor/health"))


async def get_providers(limit: Optional[int] = None, offset: Optional[int] = None):
    return _out(await _call("GET", "/providers", {"limit": limit, "offset": offset}))


async def get_dag_stats(dag_ids: Optional[List[str]] = None):
    params = {"dag_ids": dag_ids} if dag_ids else None
    return _out(await _call("GET", "/dagStats", params))


# ---------------------------------------------------------------- DAGs
async def get_dag_source(dag_id: str, version_number: Optional[int] = None):
    return _out(await _call("GET", f"/dagSources/{_q(dag_id)}", {"version_number": version_number}))


async def reparse_dag_file(dag_id: str):
    token = await _file_token(dag_id)
    return _out(await _call("PUT", f"/parseDagFile/{_q(token)}"))


async def delete_dag(dag_id: str):
    return _out(await _call("DELETE", f"/dags/{_q(dag_id)}"))


async def set_task_instances_state(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    state: str,
    include_upstream: Optional[bool] = None,
    include_downstream: Optional[bool] = None,
    include_future: Optional[bool] = None,
    include_past: Optional[bool] = None,
    dry_run: Optional[bool] = None,
):
    body = _clean({
        "new_state": state, "include_upstream": include_upstream, "include_downstream": include_downstream,
        "include_future": include_future, "include_past": include_past,
    })
    path = f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}/taskInstances/{_q(task_id)}"
    if dry_run:
        path += "/dry_run"
    return _out(await _call("PATCH", path, {"update_mask": ["new_state"]}, body))


# ---------------------------------------------------------------- DAG runs
async def post_dag_run(
    dag_id: str,
    dag_run_id: Optional[str] = None,
    logical_date: Optional[str] = None,
    data_interval_start: Optional[str] = None,
    data_interval_end: Optional[str] = None,
    conf: Optional[Dict[str, Any]] = None,
    note: Optional[str] = None,
):
    body = _clean({
        "dag_run_id": dag_run_id, "data_interval_start": data_interval_start,
        "data_interval_end": data_interval_end, "conf": conf, "note": note,
    })
    body["logical_date"] = logical_date  # required key in v2, null = "now / no logical date"
    data = await _call("POST", f"/dags/{_q(dag_id)}/dagRuns", body=body)
    if isinstance(data, dict) and data.get("dag_run_id"):
        host = _base().rsplit("/api/", 1)[0]
        data["ui_url"] = f"{host}/dags/{dag_id}/runs/{data['dag_run_id']}"
    return _out(data)


async def _patch_dag_run(dag_id: str, dag_run_id: str, **fields):
    return await _call(
        "PATCH", f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}", {"update_mask": _mask(fields)}, _clean(fields)
    )


async def update_dag_run_state(dag_id: str, dag_run_id: str, state: Optional[str] = None):
    return _out(await _patch_dag_run(dag_id, dag_run_id, state=state))


async def set_dag_run_note(dag_id: str, dag_run_id: str, note: str):
    return _out(await _patch_dag_run(dag_id, dag_run_id, note=note))


async def delete_dag_run(dag_id: str, dag_run_id: str):
    return _out(await _call("DELETE", f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}"))


async def clear_dag_run(
    dag_id: str, dag_run_id: str, dry_run: Optional[bool] = None, only_failed: Optional[bool] = None
):
    body = _clean({"dry_run": dry_run, "only_failed": only_failed})
    return _out(await _call("POST", f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}/clear", body=body))


async def get_upstream_dataset_events(dag_id: str, dag_run_id: str):
    return _out(await _call("GET", f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}/upstreamAssetEvents"))


# ---------------------------------------------------------------- task instances
async def update_task_instance(
    dag_id: str, dag_run_id: str, task_id: str, state: Optional[str] = None, note: Optional[str] = None
):
    fields = {"new_state": state, "note": note}
    path = f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}/taskInstances/{_q(task_id)}"
    return _out(await _call("PATCH", path, {"update_mask": _mask(fields)}, _clean(fields)))


async def get_log(dag_id: str, task_id: str, dag_run_id: str, task_try_number: int):
    path = f"/dags/{_q(dag_id)}/dagRuns/{_q(dag_run_id)}/taskInstances/{_q(task_id)}/logs/{int(task_try_number)}"
    data = await _call("GET", path, {"full_content": True})
    content = data.get("content") if isinstance(data, dict) else data
    if isinstance(content, list):  # structured log lines
        lines = []
        for item in content:
            if isinstance(item, dict):
                lines.append(" ".join(str(item.get(k, "")) for k in ("timestamp", "level", "event") if item.get(k)))
            else:
                lines.append(str(item))
        content = "\n".join(lines)
    return _out(content if isinstance(content, str) else data)


# ---------------------------------------------------------------- variables / pools / connections
async def update_variable(key: str, value: Optional[str] = None, description: Optional[str] = None):
    fields = {"value": value, "description": description}
    body = {"key": key, "value": value, **_clean({"description": description})}
    if value is None:  # value is required in the body; keep the current one
        body["value"] = (await _call("GET", f"/variables/{_q(key)}"))["value"]
    return _out(await _call("PATCH", f"/variables/{_q(key)}", {"update_mask": _mask(fields)}, body))


async def delete_variable(key: str):
    return _out(await _call("DELETE", f"/variables/{_q(key)}"))


async def patch_pool(
    pool_name: str,
    slots: Optional[int] = None,
    description: Optional[str] = None,
    include_deferred: Optional[bool] = None,
):
    fields = {"slots": slots, "description": description, "include_deferred": include_deferred}
    current = await _call("GET", f"/pools/{_q(pool_name)}")  # v2 validates the whole body
    body = {"pool": pool_name, "slots": current.get("slots"), "description": current.get("description"),
            "include_deferred": current.get("include_deferred", False), **_clean(fields)}
    return _out(await _call("PATCH", f"/pools/{_q(pool_name)}", {"update_mask": _mask(fields)}, body))


async def delete_pool(pool_name: str):
    return _out(await _call("DELETE", f"/pools/{_q(pool_name)}"))


async def update_connection(
    conn_id: str,
    conn_type: Optional[str] = None,
    host: Optional[str] = None,
    port: Optional[int] = None,
    login: Optional[str] = None,
    password: Optional[str] = None,
    schema: Optional[str] = None,
    extra: Optional[str] = None,
    description: Optional[str] = None,
):
    fields = {
        "conn_type": conn_type, "host": host, "port": port, "login": login, "password": password,
        "schema": schema, "extra": extra, "description": description,
    }
    body = {"connection_id": conn_id, **_clean(fields)}
    if "conn_type" not in body:  # required in the body
        body["conn_type"] = (await _call("GET", f"/connections/{_q(conn_id)}"))["conn_type"]
    return _out(await _call("PATCH", f"/connections/{_q(conn_id)}", {"update_mask": _mask(fields)}, body))


async def delete_connection(conn_id: str):
    return _out(await _call("DELETE", f"/connections/{_q(conn_id)}"))


async def test_connection(
    conn_type: str,
    host: Optional[str] = None,
    port: Optional[int] = None,
    login: Optional[str] = None,
    password: Optional[str] = None,
    schema: Optional[str] = None,
    extra: Optional[str] = None,
    conn_id: str = "mcp_connection_test",
):
    body = _clean({
        "connection_id": conn_id, "conn_type": conn_type, "host": host, "port": port, "login": login,
        "password": password, "schema": schema, "extra": extra,
    })
    return _out(await _call("POST", "/connections/test", body=body))


# ---------------------------------------------------------------- datasets (Airflow 3: assets)
async def get_datasets(
    limit: Optional[int] = None,
    offset: Optional[int] = None,
    order_by: Optional[str] = None,
    uri_pattern: Optional[str] = None,
    dag_ids: Optional[str] = None,
):
    params = {"limit": limit, "offset": offset, "order_by": order_by, "uri_pattern": uri_pattern,
              "dag_ids": dag_ids.split(",") if dag_ids else None}
    return _out(await _call("GET", "/assets", params))


async def get_dataset(uri: str):
    return _out(await _call("GET", f"/assets/{await _asset_id(uri)}"))


async def get_dataset_events(
    limit: Optional[int] = None,
    offset: Optional[int] = None,
    order_by: Optional[str] = None,
    dataset_id: Optional[int] = None,
    source_dag_id: Optional[str] = None,
    source_task_id: Optional[str] = None,
    source_run_id: Optional[str] = None,
    source_map_index: Optional[int] = None,
):
    params = {"limit": limit, "offset": offset, "order_by": order_by, "asset_id": dataset_id,
              "source_dag_id": source_dag_id, "source_task_id": source_task_id,
              "source_run_id": source_run_id, "source_map_index": source_map_index}
    return _out(await _call("GET", "/assets/events", params))


async def create_dataset_event(dataset_uri: str, extra: Optional[Dict[str, Any]] = None):
    body = _clean({"asset_id": await _asset_id(dataset_uri), "extra": extra})
    return _out(await _call("POST", "/assets/events", body=body))


async def get_dag_dataset_queued_event(dag_id: str, uri: str):
    return _out(await _call("GET", f"/dags/{_q(dag_id)}/assets/{await _asset_id(uri)}/queuedEvents"))


async def get_dag_dataset_queued_events(dag_id: str):
    return _out(await _call("GET", f"/dags/{_q(dag_id)}/assets/queuedEvents"))


async def delete_dag_dataset_queued_event(dag_id: str, uri: str):
    return _out(await _call("DELETE", f"/dags/{_q(dag_id)}/assets/{await _asset_id(uri)}/queuedEvents"))


async def delete_dag_dataset_queued_events(dag_id: str, before: Optional[str] = None):
    return _out(await _call("DELETE", f"/dags/{_q(dag_id)}/assets/queuedEvents", {"before": before}))


async def get_dataset_queued_events(uri: str):
    return _out(await _call("GET", f"/assets/{await _asset_id(uri)}/queuedEvents"))


async def delete_dataset_queued_events(uri: str, before: Optional[str] = None):
    return _out(await _call("DELETE", f"/assets/{await _asset_id(uri)}/queuedEvents", {"before": before}))


# name -> (function, description or None to keep the original)
OVERRIDES: Dict[str, tuple] = {
    "get_health": (get_health, "Get Airflow health (metadatabase, scheduler, triggerer, dag processor)"),
    "get_providers": (get_providers, None),
    "get_dag_stats": (get_dag_stats, "Get DAG run statistics per state (optionally for the given dag_ids)"),
    "get_dag_source": (get_dag_source, "Get the source code of a DAG by dag_id (Airflow 3)"),
    "reparse_dag_file": (reparse_dag_file, "Request a re-parse of the file that defines dag_id (Airflow 3)"),
    "delete_dag": (delete_dag, None),
    "set_task_instances_state": (
        set_task_instances_state,
        "Set the state of a task instance in a DAG run, optionally with upstream / downstream / "
        "future / past tasks; dry_run only lists the affected task instances (Airflow 3)",
    ),
    "post_dag_run": (
        post_dag_run,
        "Trigger a DAG by ID. Optional dag_run_id, logical_date (ISO 8601, default: none), conf (dict "
        "of params), note",
    ),
    "update_dag_run_state": (update_dag_run_state, None),
    "set_dag_run_note": (set_dag_run_note, None),
    "delete_dag_run": (delete_dag_run, None),
    "clear_dag_run": (clear_dag_run, None),
    "get_upstream_dataset_events": (get_upstream_dataset_events, "Get upstream asset (dataset) events for a DAG run"),
    "update_task_instance": (update_task_instance, "Update a task instance state and / or note"),
    "get_log": (get_log, "Get the log of a task instance try"),
    "update_variable": (update_variable, None),
    "delete_variable": (delete_variable, None),
    "patch_pool": (patch_pool, None),
    "delete_pool": (delete_pool, None),
    "update_connection": (update_connection, None),
    "delete_connection": (delete_connection, None),
    "test_connection": (
        test_connection,
        "Test a connection definition (needs [core] test_connection = Enabled in Airflow)",
    ),
    "get_datasets": (get_datasets, "List assets (Airflow 3 name for datasets)"),
    "get_dataset": (get_dataset, "Get an asset (dataset) by uri"),
    "get_dataset_events": (get_dataset_events, "List asset (dataset) events; filter by dataset_id = asset id"),
    "create_dataset_event": (create_dataset_event, "Create an asset (dataset) event for an existing asset uri"),
    "get_dag_dataset_queued_event": (get_dag_dataset_queued_event, None),
    "get_dag_dataset_queued_events": (get_dag_dataset_queued_events, None),
    "delete_dag_dataset_queued_event": (delete_dag_dataset_queued_event, None),
    "delete_dag_dataset_queued_events": (delete_dag_dataset_queued_events, None),
    "get_dataset_queued_events": (get_dataset_queued_events, None),
    "delete_dataset_queued_events": (delete_dataset_queued_events, None),
}


def patch(get_functions: Callable[[], list]) -> Callable[[], list]:
    """Wrap a src.airflow.<module>.get_all_functions so overridden tools use the v2 versions."""

    def wrapped() -> list:
        out = []
        for func, name, description, *rest in get_functions():
            if name in OVERRIDES:
                new_func, new_description = OVERRIDES[name]
                func, description = new_func, new_description or description
            out.append((func, name, description, *rest))
        return out

    return wrapped


def install() -> None:
    import src.main

    for api, get_functions in list(src.main.APITYPE_TO_FUNCTIONS.items()):
        src.main.APITYPE_TO_FUNCTIONS[api] = patch(get_functions)
