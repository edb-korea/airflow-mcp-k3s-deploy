"""Run mcp-server-apache-airflow against Airflow 3 (REST API v2 + JWT).

mcp-server-apache-airflow 0.2.x is written for Airflow 2 (REST API v1, Basic auth). Airflow 3
serves /api/v2 and only accepts JWT bearer tokens, which expire. This launcher:

1. gets a token from Airflow (POST <base>/auth/token with AIRFLOW_USERNAME / AIRFLOW_PASSWORD),
   waiting until the API server is up,
2. points the MCP server's API client at <base>/api/v2 (keeping a sub-path such as /airflow,
   which the MCP server would otherwise drop) and lets it ignore response fields the v1 client
   models do not know,
3. refreshes the token in the background (AIRFLOW_TOKEN_REFRESH_SECONDS, default 1800),
4. replaces the tools that break on API v2 with v2-native versions (airflow3_compat.py;
   AIRFLOW3_COMPAT=false turns this off),
5. starts the MCP server with the given command-line arguments (--transport http ...).

Environment:
  AIRFLOW_BASE_URL   Airflow URL including any sub-path, e.g. http://localhost:8080/airflow
  AIRFLOW_USERNAME   Airflow user (FAB) used by the MCP server
  AIRFLOW_PASSWORD
  AIRFLOW_API_VERSION            default v2
  AIRFLOW_TOKEN_REFRESH_SECONDS  default 1800 (keep it below [api_auth] jwt_expiration_time)
  AIRFLOW3_COMPAT                default true
  READ_ONLY                      true: only read tools (handled by the MCP server)
"""

import json
import logging
import os
import sys
import threading
import time
import urllib.error
import urllib.request

log = logging.getLogger("airflow3-launcher")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")

BASE_URL = os.environ["AIRFLOW_BASE_URL"].rstrip("/")
USERNAME = os.environ["AIRFLOW_USERNAME"]
PASSWORD = os.environ["AIRFLOW_PASSWORD"]
API_VERSION = os.environ.setdefault("AIRFLOW_API_VERSION", "v2")
REFRESH_SECONDS = int(os.environ.get("AIRFLOW_TOKEN_REFRESH_SECONDS", "1800"))


def fetch_token() -> str:
    body = json.dumps({"username": USERNAME, "password": PASSWORD}).encode()
    req = urllib.request.Request(
        f"{BASE_URL}/auth/token", data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)["access_token"]


def wait_for_token() -> str:
    delay = 2
    while True:
        try:
            return fetch_token()
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                log.error("Airflow rejected the MCP user '%s' (HTTP %s); retrying", USERNAME, e.code)
            else:
                log.info("Airflow not ready (HTTP %s); retrying in %ss", e.code, delay)
        except Exception as e:  # connection refused while the API server starts
            log.info("Airflow not ready (%s); retrying in %ss", e, delay)
        time.sleep(delay)
        delay = min(delay * 2, 30)


token = wait_for_token()
log.info("got an Airflow JWT for '%s' from %s/auth/token", USERNAME, BASE_URL)

# Must be set before the MCP server modules are imported: they read src.envs at import time.
os.environ["AIRFLOW_JWT_TOKEN"] = token
import src.envs  # noqa: E402

src.envs.AIRFLOW_HOST = BASE_URL  # UI links (dag.py, dagrun.py) keep the sub-path

from src.airflow import airflow_client  # noqa: E402

airflow_client.configuration.host = f"{BASE_URL}/api/{API_VERSION}"
# Airflow 3 responses contain fields the apache-airflow-client 2.x models do not define
airflow_client.configuration.discard_unknown_keys = True


def set_token(value: str) -> None:
    airflow_client.api_client.default_headers["Authorization"] = f"Bearer {value}"


set_token(token)


def refresher() -> None:
    while True:
        time.sleep(REFRESH_SECONDS)
        try:
            set_token(fetch_token())
            log.info("refreshed the Airflow JWT")
        except Exception as e:
            log.warning("token refresh failed (%s); retrying in 60s", e)
            time.sleep(60)


threading.Thread(target=refresher, name="jwt-refresher", daemon=True).start()

from src.main import main  # noqa: E402

if os.environ.get("AIRFLOW3_COMPAT", "true").lower() not in ("0", "false", "no"):
    import airflow3_compat  # noqa: E402

    airflow3_compat.install()
    log.info("Airflow 3 compatibility layer: %d tools use REST API v2 directly", len(airflow3_compat.OVERRIDES))

sys.argv[0] = "mcp-server-apache-airflow"
main()
