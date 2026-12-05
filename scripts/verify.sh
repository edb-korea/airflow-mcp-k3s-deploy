#!/usr/bin/env bash
# Check that every container runs, the Airflow API is healthy, the MCP sidecar can talk to
# Airflow, the example DAGs are loaded and the bundled connectors import. Calls everything from
# inside the Pod, so no port-forward is needed:
#
#   KUBECTL="sudo k3s kubectl" ./scripts/verify.sh
set -euo pipefail

KUBECTL="${KUBECTL:-kubectl}"
NS="airflow"

echo ">> pods and containers"
${KUBECTL} -n "${NS}" get pods -o wide
${KUBECTL} -n "${NS}" get pods -l app=airflow \
  -o jsonpath='{range .items[*].status.containerStatuses[*]}{.name}{"\tready="}{.ready}{"\trestarts="}{.restartCount}{"\n"}{end}'

echo ">> Airflow health (api-server)"
${KUBECTL} -n "${NS}" exec deploy/airflow -c api-server -- \
  curl -sf http://localhost:8080/airflow/api/v2/monitor/health | python3 -c '
import json, sys
h = json.load(sys.stdin)
for k, v in h.items():
    print("  {:16s} {}".format(k, v.get("status")))
bad = [k for k, v in h.items() if v.get("status") not in ("healthy", None)]
sys.exit(1 if bad else 0)'

echo ">> calling the MCP server inside the sidecar"
${KUBECTL} -n "${NS}" exec -i deploy/airflow -c mcp -- python - <<'PY'
import asyncio, json, re
from fastmcp import Client


async def main():
    async with Client("http://localhost:8000/mcp") as c:
        names = sorted(t.name for t in await c.list_tools())
        mode = "read-write" if "post_dag_run" in names else "read-only"
        print(f"  tools: {len(names)}  mode: {mode}")
        version = await c.call_tool("get_version", {})
        print("  get_version:", version.content[0].text[:120])
        health = await c.call_tool("get_health", {})
        print("  get_health:", {k: v.get("status") for k, v in json.loads(health.content[0].text).items()})
        dags = await c.call_tool("fetch_dags", {})
        text = dags.content[0].text
        # the original tools return str(dict) with datetime(...) values: pick the ids out
        ids = sorted(set(re.findall(r"'dag_id': '([^']+)'", text)))
        print("  fetch_dags:", ids)


asyncio.run(main())
PY

echo ">> bundled connectors (scheduler container, where tasks run)"
${KUBECTL} -n "${NS}" exec deploy/airflow -c scheduler -- python -c '
import importlib
mods = ["psycopg2", "psycopg", "MySQLdb", "pymysql", "oracledb", "pymssql", "pymongo",
        "clickhouse_connect", "clickhouse_driver", "ibm_db", "redis", "nipyapi"]
missing = []
for m in mods:
    try:
        mod = importlib.import_module(m)
        print("  {:20s} {}".format(m, getattr(mod, "__version__", "ok")))
    except Exception as e:
        missing.append(m); print("  {:20s} MISSING ({})".format(m, e))
raise SystemExit(1 if missing else 0)' 2>/dev/null

echo ">> connections"
${KUBECTL} -n "${NS}" exec deploy/airflow -c scheduler -- \
  sh -c 'airflow connections get airflow_metadb -o plain >/dev/null 2>&1 && echo "  airflow_metadb  ok"; airflow connections get nifi_default -o plain >/dev/null 2>&1 && echo "  nifi_default    ok" || echo "  nifi_default    (not configured)"' 2>/dev/null

echo ">> OK: Airflow, the MCP sidecar and the connectors work together"
