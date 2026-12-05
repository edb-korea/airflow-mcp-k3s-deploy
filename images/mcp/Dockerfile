# MCP sidecar: mcp-server-apache-airflow + a launcher that adapts it to Airflow 3 (API v2, JWT).
#
#   podman build -t airflow-mcp-server:0.2.11 images/mcp
#
# MCP_SERVER_VERSION pins the PyPI release (https://github.com/yangkyeongmo/mcp-server-apache-airflow).
FROM docker.io/library/python:3.12-slim
ARG MCP_SERVER_VERSION=0.2.11

RUN pip install --no-cache-dir "mcp-server-apache-airflow==${MCP_SERVER_VERSION}" \
 && useradd --uid 10001 --create-home --shell /usr/sbin/nologin mcp
COPY airflow3_launcher.py airflow3_compat.py /app/

USER 10001
WORKDIR /app
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
# Streamable HTTP at http://<pod>:8000/mcp
ENTRYPOINT ["python", "/app/airflow3_launcher.py"]
CMD ["--transport", "http", "--mcp-host", "0.0.0.0", "--mcp-port", "8000"]
