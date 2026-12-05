"""Check which mcp-server-apache-airflow tools work against this Airflow (3.x, REST API v2).

Runs inside the MCP sidecar (it has fastmcp) and prints one line per tool: OK / FAIL + reason.
It triggers the example DAG `example_db_connectors` and creates / deletes a test variable,
pool and connection (names start with mcp_compat_).

  KUBECTL="sudo k3s kubectl"
  $KUBECTL -n airflow exec -i deploy/airflow -c mcp -- python - < scripts/mcp_compat_check.py
"""

import asyncio
import ast
import json
import re
import time

from fastmcp import Client

DAG_ID = "example_db_connectors"
TASK_ID = "driver_versions"
RESULTS = []


def short(text: str) -> str:
    m = re.search(r"\((\d{3})\)\s*Reason: ([^\n]+)", text)
    if m:
        body = re.search(r"HTTP response body: (.+)", text)
        return f"HTTP {m.group(1)} {m.group(2).strip()} {body.group(1)[:90] if body else ''}".strip()
    return " ".join(text.split())[:140]


async def call(c, name, args=None, expect_text=None):
    try:
        r = await c.call_tool(name, args or {}, raise_on_error=False)
        text = r.content[0].text if r.content else ""
        ok = not r.is_error and (expect_text is None or expect_text in text)
        RESULTS.append((name, "OK" if ok else "FAIL", "" if ok else short(text)))
        return text if ok else None
    except Exception as e:  # noqa: BLE001
        RESULTS.append((name, "FAIL", short(str(e))))
        return None


def parse(text):
    try:
        return json.loads(text)
    except Exception:  # noqa: BLE001
        pass
    try:
        return ast.literal_eval(text)
    except Exception:  # noqa: BLE001
        return None


async def main():
    async with Client("http://localhost:8000/mcp") as c:
        tools = {t.name for t in await c.list_tools()}
        # ---- read-only: system / config / catalog ----
        for name, args in [
            ("get_version", {}), ("get_health", {}), ("get_config", {}),
            ("get_value", {"section": "core", "option": "executor"}),
            ("get_plugins", {}), ("get_providers", {}), ("get_dag_stats", {}),
            ("fetch_dags", {}), ("get_dag", {"dag_id": DAG_ID}), ("get_dag_details", {"dag_id": DAG_ID}),
            ("get_dag_tasks", {"dag_id": DAG_ID}), ("get_tasks", {"dag_id": DAG_ID}),
            ("get_task", {"dag_id": DAG_ID, "task_id": TASK_ID}),
            ("get_import_errors", {}), ("list_variables", {}), ("list_connections", {}),
            ("get_pools", {}), ("get_pool", {"pool_name": "default_pool"}),
            ("get_datasets", {}), ("get_dataset_events", {}), ("get_dag_runs_batch", {}),
            ("get_dag_runs", {"dag_id": DAG_ID}),
        ]:
            await call(c, name, args)
        logs = await call(c, "get_event_logs", {"limit": 5}) or ""
        ev = re.search(r"'event_log_id': (\d+)", logs)
        ev = ev and ev.group(1)
        if ev:
            await call(c, "get_event_log", {"event_log_id": int(ev)})
        await call(c, "get_dag_source", {"dag_id": DAG_ID}, expect_text="example_db_connectors")

        # ---- DAG run lifecycle ----
        await call(c, "unpause_dag", {"dag_id": DAG_ID})
        run_id = f"mcp_compat_{int(time.time())}"
        await call(c, "post_dag_run", {"dag_id": DAG_ID, "dag_run_id": run_id, "note": "mcp_compat_check"})
        state = None
        for _ in range(60):
            r = await c.call_tool("get_dag_run", {"dag_id": DAG_ID, "dag_run_id": run_id}, raise_on_error=False)
            m = None if r.is_error else re.search(r"'state': '(\w+)'", r.content[0].text)
            state = m.group(1) if m else None
            if state in ("success", "failed"):
                break
            await asyncio.sleep(3)
        RESULTS.append(("get_dag_run", "OK" if state else "FAIL", f"run state={state}"))
        await call(c, "list_task_instances", {"dag_id": DAG_ID, "dag_run_id": run_id})
        await call(c, "get_task_instance", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID})
        await call(c, "list_task_instance_tries", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID})
        await call(c, "get_log", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID, "task_try_number": 1})
        await call(c, "get_xcom_entries", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID})
        await call(c, "get_xcom_entry", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID, "xcom_key": "return_value"})
        await call(c, "get_upstream_dataset_events", {"dag_id": DAG_ID, "dag_run_id": run_id})
        await call(c, "set_dag_run_note", {"dag_id": DAG_ID, "dag_run_id": run_id, "note": "checked by mcp_compat_check"})
        await call(c, "clear_dag_run", {"dag_id": DAG_ID, "dag_run_id": run_id, "dry_run": True})
        await call(c, "clear_task_instances", {"dag_id": DAG_ID, "task_ids": [TASK_ID], "dry_run": True})
        await call(c, "update_dag_run_state", {"dag_id": DAG_ID, "dag_run_id": run_id, "state": "success"})
        await call(c, "get_dag_stats", {"dag_ids": [DAG_ID]})
        await call(c, "patch_dag", {"dag_id": DAG_ID, "is_paused": True})
        await call(c, "pause_dag", {"dag_id": DAG_ID})
        await call(c, "reparse_dag_file", {"dag_id": DAG_ID})
        await call(c, "set_task_instances_state",
                   {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID, "state": "success", "dry_run": True})
        await call(c, "update_task_instance", {"dag_id": DAG_ID, "dag_run_id": run_id, "task_id": TASK_ID, "note": "ok"})
        await call(c, "delete_dag_run", {"dag_id": DAG_ID, "dag_run_id": run_id})

        # ---- variables / pools / connections CRUD ----
        await call(c, "create_variable", {"key": "mcp_compat_var", "value": "1"})
        await call(c, "get_variable", {"key": "mcp_compat_var"})
        await call(c, "update_variable", {"key": "mcp_compat_var", "value": "2"})
        await call(c, "delete_variable", {"key": "mcp_compat_var"})
        await call(c, "post_pool", {"name": "mcp_compat_pool", "slots": 2})
        await call(c, "patch_pool", {"pool_name": "mcp_compat_pool", "slots": 3})
        await call(c, "delete_pool", {"pool_name": "mcp_compat_pool"})
        await call(c, "create_connection", {"conn_id": "mcp_compat_conn", "conn_type": "postgres", "host": "example", "port": 5432})
        await call(c, "get_connection", {"conn_id": "mcp_compat_conn"})
        await call(c, "update_connection", {"conn_id": "mcp_compat_conn", "conn_type": "postgres", "host": "example2"})
        await call(c, "delete_connection", {"conn_id": "mcp_compat_conn"})
        # Airflow 3 disables connection testing by default ([core] test_connection = Disabled) -> HTTP 403
        await call(c, "test_connection", {"conn_type": "postgres", "host": "airflow-postgres", "port": 5432})

        # ---- datasets (Airflow 3: assets) ----
        # assets only exist once a DAG declares them; use the first one, if any
        assets = parse(await call(c, "get_datasets", {}) or "") or {}
        uri = (assets.get("assets") or [{}])[0].get("uri")
        if uri:
            await call(c, "get_dataset", {"uri": uri})
            await call(c, "create_dataset_event", {"dataset_uri": uri})
            await call(c, "get_dataset_queued_events", {"uri": uri})
            await call(c, "get_dag_dataset_queued_events", {"dag_id": DAG_ID})

    tested = {n for n, _, _ in RESULTS}
    ok = sorted({n for n, s, _ in RESULTS if s == "OK"})
    fail = [(n, why) for n, s, why in RESULTS if s == "FAIL"]
    for n, s, why in RESULTS:
        print(f"{s:4s}  {n:30s} {why}")
    print(f"\ntools: {len(tools)}  tested: {len(tested)}  ok: {len(ok)}  fail: {len({n for n, _ in fail})}")
    untested = sorted(tools - tested)
    print("not tested:", ", ".join(untested))


asyncio.run(main())
