"""Example: the Python DB connectors bundled in the image.

- driver_versions: imports every bundled driver and returns its version (no DB needed)
- query_metadata_db: runs SQL through PostgresHook on the `airflow_metadb` connection
  (the Airflow metadata DB; deploy.sh creates it as AIRFLOW_CONN_AIRFLOW_METADB) and, on success,
  updates the asset `example_metadata_db_report` (Airflow 3 assets = 2.x datasets)

Copy the pattern for your own databases: create a connection (UI: Admin > Connections, CLI, or an
AIRFLOW_CONN_<ID> env var) and use the provider hook or SQLExecuteQueryOperator with its conn_id.
"""

import importlib

import pendulum
from airflow.sdk import Asset, dag, task

DRIVERS = {
    "PostgreSQL / WarehousePG (psycopg2)": "psycopg2",
    "PostgreSQL (psycopg 3)": "psycopg",
    "MySQL (mysqlclient)": "MySQLdb",
    "MySQL / MariaDB (PyMySQL)": "pymysql",
    "Oracle (oracledb)": "oracledb",
    "SQL Server (pymssql)": "pymssql",
    "MongoDB (pymongo)": "pymongo",
    "ClickHouse HTTP (clickhouse-connect)": "clickhouse_connect",
    "ClickHouse native (clickhouse-driver)": "clickhouse_driver",
    "IBM Db2 (ibm_db)": "ibm_db",
    "Redis (redis)": "redis",
    "SQLAlchemy": "sqlalchemy",
    "NiFi (nipyapi)": "nipyapi",
}

METADATA_REPORT = Asset("example_metadata_db_report")


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "db"],
    doc_md=__doc__,
)
def example_db_connectors():
    @task
    def driver_versions() -> dict:
        versions = {}
        for label, module in DRIVERS.items():
            try:
                mod = importlib.import_module(module)
                versions[label] = str(getattr(mod, "__version__", getattr(mod, "version", "installed")))
            except Exception as e:  # noqa: BLE001
                versions[label] = f"NOT AVAILABLE: {e}"
        for label, version in versions.items():
            print(f"{label:40s} {version}")
        return versions

    @task(outlets=[METADATA_REPORT])
    def query_metadata_db() -> list:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="airflow_metadb")
        rows = hook.get_records(
            "SELECT version(), current_database(), (SELECT count(*) FROM dag) AS dags"
        )
        print(rows)
        return [list(r) for r in rows]

    driver_versions()
    query_metadata_db()


example_db_connectors()
