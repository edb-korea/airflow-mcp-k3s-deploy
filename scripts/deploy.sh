#!/usr/bin/env bash
# Create the namespace and Secrets, apply the manifests and wait until Airflow is ready.
# Run it where kubectl can reach the cluster - normally on the k3s VM itself:
#
#   KUBECTL="sudo k3s kubectl" ./scripts/deploy.sh
#
# Re-running is safe: generated secrets (Fernet key, JWT / API secret keys, DB / MCP passwords)
# are read back from the existing Secrets and kept. The Pod restarts only when settings, Secrets
# or example DAGs actually change.
#
# Settings (environment variables):
#   AIRFLOW_ADMIN_PASSWORD  UI login for user "admin" (min 12 chars). Asked interactively on the
#                           first run (not echoed); later runs keep the stored one unless set.
#   MCP_PASSWORD            password of the Airflow user "mcp" the MCP sidecar uses (generated)
#   MCP_ROLE                Airflow role of "mcp": Admin (default) | Op | User | Viewer
#   MCP_READ_ONLY=1         MCP sidecar exposes read tools only
#   INGRESS=0               do not apply the Ingress (https://<public-host>/airflow)
#   AIRFLOW_PUBLIC_HOST     public IP or DNS name used in the browser (default: EC2 public IPv4)
#   MCP_INGRESS=1           also expose MCP at https://<public-host>/airflow-mcp/mcp (Basic auth)
#   MCP_INGRESS_USER        Basic auth user (default mcp)
#   MCP_INGRESS_PASSWORD    Basic auth password (generated and kept if unset)
#   NIFI_CONNECTION         auto (default): create the nifi_default connection from the NiFi
#                           Secret when namespace "nifi" exists | 0: never
#   AIRFLOW_IMAGE / MCP_IMAGE  image names (default airflow-mcp:3.4.0 / airflow-mcp-server:0.2.11)
#   ROLLOUT_TIMEOUT         default 15m
set -euo pipefail
cd "$(dirname "$0")/.."

KUBECTL="${KUBECTL:-kubectl}"
NS="airflow"
AIRFLOW_IMAGE="${AIRFLOW_IMAGE:-airflow-mcp:3.4.0}"
MCP_IMAGE="${MCP_IMAGE:-airflow-mcp-server:0.2.11}"
MCP_ROLE="${MCP_ROLE:-Admin}"
MCP_READ_ONLY="${MCP_READ_ONLY:-0}"
INGRESS="${INGRESS:-1}"
MCP_INGRESS="${MCP_INGRESS:-0}"
MCP_INGRESS_USER="${MCP_INGRESS_USER:-mcp}"
NIFI_CONNECTION="${NIFI_CONNECTION:-auto}"
TIMEOUT="${ROLLOUT_TIMEOUT:-15m}"

case "${MCP_ROLE}" in Admin|Op|User|Viewer) ;; *) echo "MCP_ROLE must be Admin, Op, User or Viewer." >&2; exit 1 ;; esac
case "${MCP_READ_ONLY}" in 1|true) MCP_READ_ONLY=true ;; *) MCP_READ_ONLY=false ;; esac

# ---------- helpers ----------
# value of a key in an existing Secret ("" if missing)
secret_get() { ${KUBECTL} -n "${NS}" get secret "$1" -o "jsonpath={.data.$2}" 2>/dev/null | base64 -d 2>/dev/null || true; }
rand_hex() { openssl rand -hex "$1"; }
apply_secret() {  # name, then key=value lines on stdin (values never on the command line)
  local name="$1" f; f="$(mktemp)"; chmod 600 "${f}"
  cat > "${f}"
  ${KUBECTL} -n "${NS}" create secret generic "${name}" --from-env-file="${f}" --dry-run=client -o yaml \
    | ${KUBECTL} apply -f - >/dev/null
  rm -f "${f}"
  echo "   secret/${name} applied"
}

${KUBECTL} create namespace "${NS}" --dry-run=client -o yaml | ${KUBECTL} apply -f - >/dev/null

# ---------- passwords and keys (kept across runs) ----------
ADMIN_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-$(secret_get airflow-users admin_password)}"
if [ -z "${ADMIN_PASSWORD}" ]; then
  read -r -s -p "Airflow 'admin' password (min 12 chars): " ADMIN_PASSWORD; echo
  read -r -s -p "Repeat password: " confirm; echo
  [ "${ADMIN_PASSWORD}" = "${confirm}" ] || { echo "Passwords do not match (keyboard in English mode?)." >&2; exit 1; }
  unset confirm
fi
if ! printf '%s' "${ADMIN_PASSWORD}" | iconv -f UTF-8 -t UTF-8 >/dev/null 2>&1 \
   || printf '%s' "${ADMIN_PASSWORD}" | LC_ALL=C grep -q '[[:cntrl:]]'; then
  echo "The password contains invalid UTF-8 or control characters (Korean IME on?). Type it again in English mode." >&2
  exit 1
fi
[ "${#ADMIN_PASSWORD}" -ge 12 ] || { echo "The admin password must be at least 12 characters." >&2; exit 1; }

MCP_PASSWORD="${MCP_PASSWORD:-$(secret_get airflow-users mcp_password)}"; MCP_PASSWORD="${MCP_PASSWORD:-$(rand_hex 16)}"
PG_PASSWORD="$(secret_get airflow-postgres password)"; PG_PASSWORD="${PG_PASSWORD:-$(rand_hex 16)}"
FERNET_KEY="$(secret_get airflow-env AIRFLOW__CORE__FERNET_KEY)"
FERNET_KEY="${FERNET_KEY:-$(openssl rand -base64 32 | tr '+/' '-_')}"
JWT_SECRET="$(secret_get airflow-env AIRFLOW__API_AUTH__JWT_SECRET)"; JWT_SECRET="${JWT_SECRET:-$(rand_hex 32)}"
API_SECRET="$(secret_get airflow-env AIRFLOW__API__SECRET_KEY)"; API_SECRET="${API_SECRET:-$(rand_hex 32)}"

# ---------- optional NiFi connection (https://github.com/edb-korea/nifi-mcp-k3s-deploy) ----------
NIFI_CONN=""
if [ "${NIFI_CONNECTION}" != "0" ] && ${KUBECTL} -n nifi get secret nifi-credentials >/dev/null 2>&1; then
  nifi_user="$(${KUBECTL} -n nifi get secret nifi-credentials -o jsonpath='{.data.username}' | base64 -d)"
  nifi_pass="$(${KUBECTL} -n nifi get secret nifi-credentials -o jsonpath='{.data.password}' | base64 -d)"
  NIFI_CONN="$(NIFI_USER="${nifi_user}" NIFI_PASS="${nifi_pass}" python3 -c '
import json, os
print(json.dumps({"conn_type": "http", "host": "nifi.nifi.svc.cluster.local", "port": 8443, "schema": "https",
                  "login": os.environ["NIFI_USER"], "password": os.environ["NIFI_PASS"], "extra": {"verify_ssl": False}}))')"
  unset nifi_user nifi_pass
fi

# ---------- public host (Ingress / base_url) ----------
PUBLIC_HOST="${AIRFLOW_PUBLIC_HOST:-}"
if [ -z "${PUBLIC_HOST}" ] && [ "${INGRESS}" != "0" ]; then
  imds_token="$(curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token \
    -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null || true)"
  if [ -n "${imds_token}" ]; then
    PUBLIC_HOST="$(curl -s -m 2 -H "X-aws-ec2-metadata-token: ${imds_token}" \
      http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || true)"
    case "${PUBLIC_HOST}" in *[!0-9.]*) PUBLIC_HOST="" ;; esac
  fi
fi
if [ -n "${PUBLIC_HOST}" ]; then BASE_URL="https://${PUBLIC_HOST}/airflow"; else BASE_URL="http://localhost:8080/airflow"; fi

# ---------- images present? ----------
K3S_BIN="$(command -v k3s 2>/dev/null || echo /usr/local/bin/k3s)"
K3S_CTR="${K3S_CTR:-sudo ${K3S_BIN} ctr}"
if command -v k3s >/dev/null 2>&1 || [ -x "${K3S_BIN}" ]; then
  imgs="$(${K3S_CTR} images ls -q 2>/dev/null || true)"
  for img in "${AIRFLOW_IMAGE}" "${MCP_IMAGE}"; do
    echo "${imgs}" | grep -q "${img}" || echo "WARNING: image ${img} is not in k3s containerd yet (run scripts/build-on-vm.sh)." >&2
  done
fi

# ---------- Secrets ----------
echo ">> Secrets"
apply_secret airflow-postgres <<EOT
password=${PG_PASSWORD}
EOT
{
  echo "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:${PG_PASSWORD}@airflow-postgres:5432/airflow"
  echo "AIRFLOW__CORE__FERNET_KEY=${FERNET_KEY}"
  echo "AIRFLOW__API_AUTH__JWT_SECRET=${JWT_SECRET}"
  echo "AIRFLOW__API__SECRET_KEY=${API_SECRET}"
  echo "AIRFLOW_CONN_AIRFLOW_METADB=postgres://airflow:${PG_PASSWORD}@airflow-postgres:5432/airflow"
  [ -z "${NIFI_CONN}" ] || echo "AIRFLOW_CONN_NIFI_DEFAULT=${NIFI_CONN}"
} | apply_secret airflow-env
apply_secret airflow-users <<EOT
admin_password=${ADMIN_PASSWORD}
mcp_password=${MCP_PASSWORD}
EOT

# ---------- example DAGs ----------
echo ">> example DAGs (dags/ -> ConfigMap airflow-example-dags)"
${KUBECTL} -n "${NS}" create configmap airflow-example-dags --from-file=dags/ --dry-run=client -o yaml \
  | ${KUBECTL} apply -f - >/dev/null

# Restart the Pod when settings (incl. the airflow-config ConfigMap), Secrets or DAG examples change
checksum="$( { cat dags/* manifests/airflow.yaml; echo "${MCP_ROLE} ${MCP_READ_ONLY} ${BASE_URL}";
               printf '%s' "${ADMIN_PASSWORD}${MCP_PASSWORD}${PG_PASSWORD}${FERNET_KEY}${JWT_SECRET}${API_SECRET}${NIFI_CONN}"; } \
             | sha256sum | cut -c1-16)"

echo ">> applying manifests (images: ${AIRFLOW_IMAGE}, ${MCP_IMAGE}; MCP role ${MCP_ROLE}, read-only ${MCP_READ_ONLY}; base_url ${BASE_URL})"
sed -e "s|airflow-mcp:3.4.0|${AIRFLOW_IMAGE}|" \
    -e "s|image: airflow-mcp-server:0.2.11|image: ${MCP_IMAGE}|" \
    -e "s|AIRFLOW__API__BASE_URL: \"http://localhost:8080/airflow\"|AIRFLOW__API__BASE_URL: \"${BASE_URL}\"|" \
    -e "s|MCP_ROLE: Admin|MCP_ROLE: ${MCP_ROLE}|" \
    -e "/name: READ_ONLY/{n;s|value: \"[a-z]*\"|value: \"${MCP_READ_ONLY}\"|}" \
    -e "s|config-checksum: \"none\"|config-checksum: \"${checksum}\"|" \
    manifests/airflow.yaml | ${KUBECTL} apply -f -

if [ "${INGRESS}" != "0" ]; then
  echo ">> applying Ingress (Traefik): /airflow"
  ${KUBECTL} apply -f manifests/airflow-ingress.yaml
fi
if [ "${MCP_INGRESS}" = "1" ]; then
  MCP_INGRESS_PASSWORD="${MCP_INGRESS_PASSWORD:-$(secret_get airflow-mcp-basic-auth password)}"
  MCP_INGRESS_PASSWORD="${MCP_INGRESS_PASSWORD:-$(rand_hex 16)}"
  f="$(mktemp)"; chmod 600 "${f}"
  printf 'username=%s\npassword=%s\n' "${MCP_INGRESS_USER}" "${MCP_INGRESS_PASSWORD}" > "${f}"
  ${KUBECTL} -n "${NS}" create secret generic airflow-mcp-basic-auth --type=kubernetes.io/basic-auth \
    --from-env-file="${f}" --dry-run=client -o yaml | ${KUBECTL} apply -f - >/dev/null
  rm -f "${f}"
  echo ">> applying MCP Ingress (Traefik Basic auth): /airflow-mcp/mcp"
  ${KUBECTL} apply -f manifests/airflow-mcp-ingress.yaml
else
  ${KUBECTL} -n "${NS}" delete ingress/airflow-mcp --ignore-not-found >/dev/null 2>&1 || true
fi

echo ">> waiting for PostgreSQL and Airflow (first start takes a few minutes, timeout ${TIMEOUT})"
${KUBECTL} -n "${NS}" rollout status deploy/airflow-postgres --timeout="${TIMEOUT}"
${KUBECTL} -n "${NS}" rollout status deploy/airflow --timeout="${TIMEOUT}"
${KUBECTL} -n "${NS}" get pods -o wide

echo
echo "Done. Next: ./scripts/verify.sh   (same KUBECTL setting)"
if [ -n "${PUBLIC_HOST}" ]; then
  echo "Airflow UI : https://${PUBLIC_HOST}/airflow  (self-signed certificate warning; open TCP 443 in the security group)"
else
  echo "Airflow UI : kubectl -n ${NS} port-forward svc/airflow 8080:8080, then http://localhost:8080/airflow"
fi
echo "Login      : admin / (AIRFLOW_ADMIN_PASSWORD; stored in Secret airflow-users)"
if [ -n "${NIFI_CONN}" ]; then
  echo "NiFi conn  : nifi_default -> https://nifi.nifi.svc.cluster.local:8443"
else
  echo "NiFi conn  : not created (no NiFi Secret on this k3s)"
fi
if [ "${MCP_INGRESS}" = "1" ]; then
  echo "MCP        : https://${PUBLIC_HOST:-<public-host>}/airflow-mcp/mcp  (Basic auth user ${MCP_INGRESS_USER}; password: ${KUBECTL} -n ${NS} get secret airflow-mcp-basic-auth -o jsonpath='{.data.password}' | base64 -d)"
else
  echo "MCP        : kubectl -n ${NS} port-forward svc/airflow-mcp 8000:8000, then http://localhost:8000/mcp"
fi
