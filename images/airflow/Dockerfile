# Airflow image with extra DB connectors and nipyapi.
# (PY_MINOR, not PYTHON_VERSION: the base image sets PYTHON_VERSION=3.12.x as an ENV.)
#
#   podman build -t airflow-mcp:3.4.0 images/airflow
#
# Packages are installed with the official constraints file of this Airflow/Python version.
# Packages that are not in the constraints file (nipyapi, clickhouse-*, ibm-db) are resolved
# against the constrained versions of their dependencies.
ARG AIRFLOW_VERSION=3.4.0
ARG PY_MINOR=3.12
FROM docker.io/apache/airflow:${AIRFLOW_VERSION}-python${PY_MINOR}
ARG AIRFLOW_VERSION
ARG PY_MINOR

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_MINOR}.txt" \
 && pip check
