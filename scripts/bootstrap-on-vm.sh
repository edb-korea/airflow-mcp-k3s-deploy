#!/usr/bin/env bash
# One command on the k3s VM: build both images, deploy Airflow + MCP, and verify.
#
#   ./scripts/bootstrap-on-vm.sh
#
# Runs build-on-vm.sh, deploy.sh and verify.sh in order (see their headers for settings, e.g.
# AIRFLOW_ADMIN_PASSWORD, MCP_READ_ONLY, MCP_INGRESS). KUBECTL defaults to "sudo k3s kubectl".
set -euo pipefail
cd "$(dirname "$0")/.."

K3S_BIN="$(command -v k3s 2>/dev/null || echo /usr/local/bin/k3s)"
export KUBECTL="${KUBECTL:-sudo ${K3S_BIN} kubectl}"

echo "=== 1/3 build images on this VM ==="
./scripts/build-on-vm.sh
echo
echo "=== 2/3 deploy Airflow + MCP sidecar ==="
./scripts/deploy.sh
echo
echo "=== 3/3 verify ==="
./scripts/verify.sh
