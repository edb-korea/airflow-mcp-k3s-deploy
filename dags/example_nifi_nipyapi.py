"""Example: control Apache NiFi from Airflow with nipyapi.

Uses the Airflow connection `nifi_default` (conn_type http, host, port, login, password). When NiFi
runs on the same k3s (https://github.com/edb-korea/nifi-mcp-k3s-deploy), deploy.sh creates it
from the NiFi Secret: https://nifi.nifi.svc.cluster.local:8443, single-user login.

Trigger with params (UI: Trigger DAG w/ config, or the MCP tool post_dag_run):
  {"action": "status"}                                  NiFi version + root process group status
  {"action": "start", "process_group": "<PG name>"}     start every component in the group
  {"action": "stop",  "process_group": "<PG name>"}     stop it
"""

import pendulum
from airflow.sdk import BaseHook, Param, dag, task


def nifi_login():
    import nipyapi

    conn = BaseHook.get_connection("nifi_default")
    scheme = conn.schema or "https"
    url = f"{scheme}://{conn.host}:{conn.port or 8443}/nifi-api"
    # NiFi's generated certificate is self-signed
    nipyapi.config.nifi_config.verify_ssl = bool(conn.extra_dejson.get("verify_ssl", False))
    nipyapi.config.disable_insecure_request_warnings = True
    nipyapi.utils.set_endpoint(url, ssl=scheme == "https", login=True, username=conn.login, password=conn.password)
    return nipyapi


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "nifi"],
    params={
        "action": Param("status", enum=["status", "start", "stop"]),
        "process_group": Param("", type="string", description="Process group name (start / stop)"),
    },
    doc_md=__doc__,
)
def example_nifi_nipyapi():
    @task
    def nifi(params=None) -> dict:
        nipyapi = nifi_login()
        version = nipyapi.system.get_nifi_version_info().ni_fi_version
        action = params["action"]
        if action == "status":
            root_id = nipyapi.canvas.get_root_pg_id()
            root = nipyapi.canvas.get_process_group_status(root_id, detail="all")  # ProcessGroupEntity
            groups = [pg.component.name for pg in nipyapi.canvas.list_all_process_groups(root_id) if pg.id != root_id]
            result = {
                "nifi_version": version,
                "process_groups": groups,
                "running": root.running_count,
                "stopped": root.stopped_count,
                "invalid": root.invalid_count,
                "flowfiles_queued": root.status.aggregate_snapshot.flow_files_queued,
            }
        else:
            name = params["process_group"]
            pg = nipyapi.canvas.get_process_group(name, identifier_type="name", greedy=False)
            if not pg:
                raise ValueError(f"process group '{name}' not found")
            if isinstance(pg, list):
                raise ValueError(f"{len(pg)} process groups are named '{name}'")
            nipyapi.canvas.schedule_process_group(pg.id, scheduled=(action == "start"))
            result = {"nifi_version": version, "process_group": name, "action": action}
        print(result)
        return result

    nifi()


example_nifi_nipyapi()
