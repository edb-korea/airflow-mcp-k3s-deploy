#!/usr/bin/env bash
# Remove the Airflow + MCP deployment.
#
#   KUBECTL="sudo k3s kubectl" ./scripts/uninstall.sh           # keep data (PVCs) and Secrets
#   KUBECTL="sudo k3s kubectl" ./scripts/uninstall.sh --purge   # delete the namespace and ALL data
set -euo pipefail

KUBECTL="${KUBECTL:-kubectl}"
NAMESPACE="airflow"

if [ "${1:-}" = "--purge" ]; then
  echo "This deletes namespace '${NAMESPACE}' including the Airflow metadata DB, DAGs and logs. It cannot be undone."
  read -r -p "Type the namespace name to confirm: " answer
  [ "${answer}" = "${NAMESPACE}" ] || { echo "Aborted."; exit 1; }
  ${KUBECTL} delete namespace "${NAMESPACE}"
else
  ${KUBECTL} -n "${NAMESPACE}" delete ingress/airflow ingress/airflow-http-redirect ingress/airflow-mcp \
    middleware.traefik.io/redirect-https middleware.traefik.io/mcp-basic-auth middleware.traefik.io/mcp-strip-prefix \
    --ignore-not-found 2>/dev/null || true
  ${KUBECTL} -n "${NAMESPACE}" delete deployment/airflow deployment/airflow-postgres \
    service/airflow service/airflow-mcp service/airflow-postgres --ignore-not-found
  echo "Deployments removed. Data (PVCs airflow-data, airflow-postgres-data) and Secrets were kept; use --purge to delete them."
fi
