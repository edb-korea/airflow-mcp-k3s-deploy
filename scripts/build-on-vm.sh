#!/usr/bin/env bash
# Build the two images ON the k3s VM and import them into k3s' containerd:
#   airflow-mcp:3.4.0          Airflow 3.4.0 + DB connectors + nipyapi   (images/airflow)
#   airflow-mcp-server:0.2.11  MCP sidecar + Airflow 3 launcher         (images/mcp)
# They are built for the VM's own CPU architecture (no cross-build, no image transfer).
#
#   ./scripts/build-on-vm.sh
#   ONLY=mcp ./scripts/build-on-vm.sh          # just one image (airflow | mcp)
#
# Needs Docker or Podman (k3s ships no image builder):
#   Amazon Linux 2023 : sudo dnf install -y docker && sudo systemctl enable --now docker
#   RHEL / Rocky      : sudo dnf install -y podman
#   Ubuntu / Debian   : sudo apt-get install -y podman      (or docker.io)
#
# Settings (environment variables):
#   AIRFLOW_IMAGE       default airflow-mcp:3.4.0
#   MCP_IMAGE           default airflow-mcp-server:0.2.11
#   AIRFLOW_VERSION     default 3.4.0      (images/airflow build arg)
#   MCP_SERVER_VERSION  default 0.2.11     (images/mcp build arg, PyPI mcp-server-apache-airflow)
#   BUILDER             docker | podman    (default: whichever is installed, docker first)
#   K3S_CTR             command that reaches k3s' containerd (default "sudo <path-to-k3s> ctr")
set -euo pipefail
cd "$(dirname "$0")/.."

AIRFLOW_IMAGE="${AIRFLOW_IMAGE:-airflow-mcp:3.4.0}"
MCP_IMAGE="${MCP_IMAGE:-airflow-mcp-server:0.2.11}"
AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.4.0}"
MCP_SERVER_VERSION="${MCP_SERVER_VERSION:-0.2.11}"
ONLY="${ONLY:-}"
# Absolute path: sudo's secure_path (RHEL/Rocky/AL) often omits /usr/local/bin, where k3s lives
K3S_BIN="$(command -v k3s 2>/dev/null || echo /usr/local/bin/k3s)"
K3S_CTR="${K3S_CTR:-sudo ${K3S_BIN} ctr}"
BUILDER="${BUILDER:-}"

if [ -z "${BUILDER}" ]; then
  for candidate in docker podman; do
    if command -v "${candidate}" >/dev/null 2>&1; then BUILDER="${candidate}"; break; fi
  done
fi
[ -n "${BUILDER}" ] || { echo "Neither docker nor podman is installed (see the header of this script)." >&2; exit 1; }
command -v "${BUILDER}" >/dev/null 2>&1 || { echo "BUILDER '${BUILDER}' is not installed." >&2; exit 1; }

# Fully qualified name, so the reference k3s stores matches `image:` in the manifest
qualify() { case "$1" in */*) echo "$1" ;; *) echo "docker.io/library/$1" ;; esac; }

build_and_import() {  # image context build-arg...
  local ref; ref="$(qualify "$1")"; local ctx="$2"; shift 2
  local args=()
  for a in "$@"; do args+=(--build-arg "$a"); done
  # docker format keeps the base image's SHELL instruction (podman's OCI default drops it)
  local fmt=(); [ "${BUILDER}" = "podman" ] && fmt=(--format docker)
  echo ">> building ${ref} from ${ctx} with ${BUILDER}"
  "${BUILDER}" build "${fmt[@]}" "${args[@]}" -t "${ref}" "${ctx}"
  echo ">> importing ${ref} into k3s containerd"
  if [ "${BUILDER}" = "podman" ]; then
    podman save --format docker-archive "${ref}" | ${K3S_CTR} images import -
  else
    "${BUILDER}" save "${ref}" | ${K3S_CTR} images import -
  fi
}

if [ -z "${ONLY}" ] || [ "${ONLY}" = "airflow" ]; then
  build_and_import "${AIRFLOW_IMAGE}" images/airflow "AIRFLOW_VERSION=${AIRFLOW_VERSION}"
fi
if [ -z "${ONLY}" ] || [ "${ONLY}" = "mcp" ]; then
  build_and_import "${MCP_IMAGE}" images/mcp "MCP_SERVER_VERSION=${MCP_SERVER_VERSION}"
fi
${K3S_CTR} images ls -q | grep -E "airflow-mcp" || true
echo ">> done. Deploy with: ./scripts/deploy.sh   (after a rebuild of a running install: rollout restart, see README)"
