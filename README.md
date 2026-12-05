# airflow-mcp-k3s-deploy

k3s(Kubernetes)에 **Apache Airflow 3.4.0**과 **[mcp-server-apache-airflow](https://github.com/yangkyeongmo/mcp-server-apache-airflow) MCP 서버**를
한 Pod 안의 사이드카로 배포하는 매니페스트, 스크립트와 Ansible 코드입니다. AI 에이전트(Claude, Open WebUI 등)가 MCP로
Airflow의 DAG, 실행, 로그, 변수, 커넥션을 조회하고 운영할 수 있습니다.

Airflow 이미지에는 **Python DB 커넥터**(PostgreSQL/WarehousePG, MySQL, Oracle, SQL Server, MongoDB, ClickHouse, Db2, Redis …)와
**NiFi 제어 SDK [nipyapi](https://github.com/Chaffelson/nipyapi)** 가 들어 있습니다. 같은 k3s에
[nifi-mcp-k3s-deploy](https://github.com/edb-korea/nifi-mcp-k3s-deploy)로 NiFi가 떠 있으면 `nifi_default` 커넥션을 자동으로 만듭니다.

```
┌──────────────────────────────── k3s VM ─────────────────────────────────────┐
│  namespace airflow                                                           │
│  Pod "airflow" (한 Pod = 같은 localhost)                                      │
│   ┌──────────────┐ ┌───────────┐ ┌──────────────┐ ┌───────────┐ ┌──────────┐ │
│   │ api-server   │ │ scheduler │ │ dag-processor│ │ triggerer │ │ mcp      │ │
│   │ 8080 UI/API  │ │ Local     │ │ DAG 파싱      │ │ deferrable│ │ 사이드카  │ │
│   │ /airflow     │ │ Executor  │ │              │ │           │ │ 8000/mcp │ │
│   └──────▲───────┘ └───────────┘ └──────────────┘ └───────────┘ └────┬─────┘ │
│          │            http://localhost:8080/airflow/api/v2 (JWT)  ◄──┘       │
│   PVC airflow-data (dags/, logs/)     Secret airflow-env / airflow-users     │
│   Pod "airflow-postgres" (PostgreSQL 17, 메타데이터 DB, PVC 5Gi)              │
│   Service airflow (8080)   Service airflow-mcp (8000, ClusterIP)             │
└──────────▲──────────────────────────────────────────▲───────────────────────┘
           │ Traefik Ingress                           │ (선택) Traefik Ingress + Basic auth
   https://<퍼블릭 IP>/airflow                 https://<퍼블릭 IP>/airflow-mcp/mcp
```

## 구성 요소

| 구성 | 버전 / 이미지 | 비고 |
|---|---|---|
| Apache Airflow | 3.4.0 (Python 3.12), `airflow-mcp:3.4.0` | `apache/airflow:3.4.0-python3.12` + 커넥터. 공식 constraints 파일로 설치하고 `pip check` 통과 |
| 실행 방식 | LocalExecutor | 태스크는 `scheduler` 컨테이너 안에서 실행 |
| 인증 | FAB auth manager | UI 사용자 `admin`, MCP용 사용자 `mcp`(기본 역할 Admin) |
| 메타데이터 DB | PostgreSQL 17 | 별도 Pod `airflow-postgres` |
| MCP 서버 | mcp-server-apache-airflow 0.2.11, `airflow-mcp-server:0.2.11` | Streamable HTTP `:8000/mcp`, 도구 68개 |
| Airflow 3 호환 계층 | `images/mcp/airflow3_launcher.py`, `airflow3_compat.py` | JWT 발급·갱신, `/airflow` 하위 경로, API v2 호환(아래 참고) |
| Ingress | k3s 기본 Traefik | `/airflow`(UI/API), 선택 `/airflow-mcp`(MCP, Basic auth) |

### MCP 서버와 Airflow 3

mcp-server-apache-airflow 0.2.x는 Airflow 2(REST API v1, Basic auth)용입니다. Airflow 3는 `/api/v2`만 제공하고 JWT 토큰만 받습니다.
그래서 사이드카는 원본 서버를 그대로 띄우지 않고 런처(`airflow3_launcher.py`)로 감쌉니다.

1. `POST /airflow/auth/token`으로 `mcp` 사용자의 JWT를 받고 30분마다 갱신합니다(`AIRFLOW_TOKEN_REFRESH_SECONDS`).
2. API 클라이언트를 `http://localhost:8080/airflow/api/v2`로 향하게 하고, v1 모델에 없는 응답 필드를 무시하게 합니다.
3. v2에서 깨지는 도구 32개(경로, 요청 본문, DELETE 204, datasets→assets 변경)는 v2를 직접 호출하는 구현으로 바꿉니다(`airflow3_compat.py`).
   도구 이름은 그대로이므로 MCP 클라이언트에서는 차이가 없습니다. `AIRFLOW3_COMPAT=false`로 끌 수 있습니다.

## 검증 상태

| 항목 | 상태 |
|---|---|
| 이미지 빌드(Podman, x86_64)와 k3s containerd 임포트(`build-on-vm.sh`) | 통과 |
| `deploy.sh`로 배포, 재실행(Secret 유지), 설정 변경 시 Pod 재시작 | 통과 |
| `verify.sh`: 5개 컨테이너 Ready, health 4종 healthy, MCP 호출, 커넥터 12종 import, 커넥션 | 통과 |
| MCP 도구 live 테스트(`scripts/mcp_compat_check.py`, DAG 실행 생명주기, 변수/풀/커넥션 CRUD, assets 포함) | **61개 중 60개 통과**. 실패 1개 `test_connection`은 Airflow 3 기본 정책(아래) |
| 예제 DAG `example_db_connectors`(드라이버 버전, PostgresHook로 메타 DB 조회, asset 갱신) | 통과 |
| 예제 DAG `example_nifi_nipyapi` `status`(같은 k3s의 NiFi 2.11.0에 로그인, 프로세스 그룹 조회) | 통과. `start`/`stop`은 실제 플로우를 움직이므로 테스트하지 않음 |
| Ingress: `https://<IP>/airflow` UI, JWT 발급과 REST API, HTTP→HTTPS 리다이렉트, 로그인 리다이렉트가 https 유지 | 통과(VM 안에서 `--resolve`로 확인) |
| MCP Ingress(`MCP_INGRESS=1`): 인증 없음/틀린 비밀번호 401, 올바른 Basic auth로 MCP `initialize` 200 | 통과 |
| Ansible(`ansible_connection: local`): 배포 성공, 재실행 `changed=0` | 통과 |
| arm64, Docker 빌더, 원격 SSH 대상 Ansible, CeleryExecutor/KubernetesExecutor, LDAP/OIDC 로그인 | 미검증 |

테스트 환경: Rocky/RHEL 9 계열 EC2(16 vCPU, 30 GB), k3s + Traefik, Podman. 같은 k3s에 NiFi(namespace `nifi`)가 함께 떠 있음.

## 사전 준비

- **k3s**가 설치된 VM 1대 (Traefik과 local-path 스토리지 포함, k3s 기본값). 설치: `curl -sfL https://get.k3s.io | sh -`
- 메모리 **4 GB 이상 여유**(Airflow 컨테이너 5개 요청 합계 약 2.6 GB, 한도 약 9.5 GB), 디스크 **20 GB 이상**(Airflow 이미지 약 2.7 GB + PVC 15 GiB)
- 이미지 빌더: Docker 또는 Podman (k3s에는 빌더가 없습니다)

```bash
# Amazon Linux 2023
sudo dnf install -y docker && sudo systemctl enable --now docker && sudo usermod -aG docker $USER
# RHEL / Rocky
sudo dnf install -y podman
# Ubuntu / Debian
sudo apt-get install -y podman
```

- 인터넷 연결: 빌드 중 Docker Hub(`apache/airflow`, `python`), PyPI, GitHub(constraints 파일)에 접근합니다.
- 외부 접속을 하려면 보안 그룹(방화벽)에 인바운드 **TCP 443**(HTTP 리다이렉트를 쓰려면 80도)을 엽니다.

## 배포

### 방법 A: VM에서 한 번에 (빌드 → 배포 → 검증)

```bash
git clone https://github.com/edb-korea/airflow-mcp-k3s-deploy.git
cd airflow-mcp-k3s-deploy
./scripts/bootstrap-on-vm.sh          # admin 비밀번호(12자 이상)를 물어봅니다
```

단계별로 하려면:

```bash
./scripts/build-on-vm.sh                              # 두 이미지 빌드 + k3s 임포트 (Airflow 이미지는 약 10분)
KUBECTL="sudo k3s kubectl" ./scripts/deploy.sh        # 첫 실행에 admin 비밀번호 입력 (또는 AIRFLOW_ADMIN_PASSWORD)
KUBECTL="sudo k3s kubectl" ./scripts/verify.sh
```

`deploy.sh`는 다음을 합니다.

- namespace `airflow`, Secret 3개를 만듭니다.
  - `airflow-postgres`: 메타 DB 비밀번호
  - `airflow-env`: DB 연결, Fernet key, JWT/API secret, 커넥션 `airflow_metadb`·`nifi_default`
  - `airflow-users`: `admin`·`mcp` 비밀번호
- 생성한 값은 다음 실행에서 Secret에서 읽어 그대로 씁니다.
- 예제 DAG를 ConfigMap으로 올리고, 매니페스트를 적용하고, 기동을 기다립니다.
- 첫 기동 때 init 컨테이너가 다음을 합니다.
  - `airflow db migrate`
  - 사용자 `admin`/`mcp` 생성
  - 예제 DAG를 `dags/examples/`로 복사

### 방법 B: Ansible

```bash
cd ansible
cp inventory.example.yml inventory.yml                 # 호스트 설정 (VM 자신에서 돌리면 ansible_connection: local)
cp group_vars/airflow/vault.example.yml group_vars/airflow/vault.yml
ansible-vault encrypt group_vars/airflow/vault.yml     # airflow_admin_password 설정 (12자 이상)
ansible-playbook site.yml --ask-vault-pass
```

역할 `airflow_k3s`의 단계:

1. k3s와 노드 상태를 확인합니다.
2. repo의 `images/ manifests/ dags/ scripts/`를 `/opt/airflow-mcp-k3s-deploy`로 복사합니다.
3. containerd에 없는 이미지만 `build-on-vm.sh`로 빌드합니다. 빌더가 없으면 podman을 설치합니다.
4. `deploy.sh`를 실행합니다(`no_log`).
5. `verify.sh`를 재시도하며 확인합니다.

다시 실행해도 안전합니다. 바뀐 것이 없으면 `changed=0`입니다.

주요 변수(`roles/airflow_k3s/defaults/main.yml`):

| 변수 | 기본값 | 설명 |
|---|---|---|
| `airflow_admin_password` | (필수, vault) | UI 사용자 `admin` 비밀번호 |
| `airflow_mcp_role` | `Admin` | MCP가 쓰는 `mcp` 사용자의 역할: Admin / Op / User / Viewer |
| `airflow_mcp_read_only` | `false` | `true`: 조회 도구만 노출 |
| `airflow_ingress` | `true` | `https://<host>/airflow` Ingress |
| `airflow_public_host` | `""` | 브라우저에서 쓸 IP/도메인. 비우면 EC2 메타데이터의 퍼블릭 IPv4 |
| `airflow_mcp_ingress` | `false` | `true`: `https://<host>/airflow-mcp/mcp`를 Basic auth로 노출 |
| `airflow_mcp_ingress_user` / `_password` | `mcp` / 자동 생성 | MCP Ingress Basic auth |
| `airflow_nifi_connection` | `auto` | NiFi Secret이 있으면 `nifi_default` 생성. `"0"`: 안 함 |
| `airflow_rebuild_images` | `false` | `true`: 이미지를 다시 빌드하고 Pod 재시작 |
| `airflow_version` / `airflow_mcp_server_version` | `3.4.0` / `0.2.11` | 빌드 버전 |

## 외부 접속

### Airflow UI와 REST API (Ingress)

`deploy.sh`가 Traefik Ingress를 적용합니다(`manifests/airflow-ingress.yaml`). Airflow는 하위 경로 `/airflow`로 서비스되므로
같은 VM의 NiFi(`/nifi`) 같은 다른 앱과 443 포트를 함께 씁니다.

| 주소 | 내용 |
|---|---|
| `https://<퍼블릭 IP>/airflow` | Airflow UI. 사용자 `admin`, 배포 때 정한 비밀번호 |
| `http://<퍼블릭 IP>/airflow` | HTTPS로 301 리다이렉트 |
| `https://<퍼블릭 IP>/airflow/api/v2/...` | REST API v2 (JWT 필요) |
| `https://<퍼블릭 IP>/airflow/docs` | API 문서(Swagger) |

1. AWS 보안 그룹에 인바운드 TCP 443(필요하면 80)을 엽니다. 소스는 사용하는 IP로 제한하세요.
2. 브라우저에서 `https://<퍼블릭 IP>/airflow`를 엽니다. 인증서는 Traefik 기본 자체 서명이라 경고가 뜹니다. 도메인과 인증서가 있으면 아래 "TLS 인증서"를 보세요.
3. 도메인으로 접속하면 `AIRFLOW_PUBLIC_HOST=airflow.example.com ./scripts/deploy.sh`(Ansible: `airflow_public_host`)로 다시 배포합니다. Airflow의 `base_url`이 이 값으로 정해집니다.

REST API 예시(JWT 발급 후 호출):

```bash
H=<퍼블릭 IP>
TOKEN=$(curl -sk -X POST "https://$H/airflow/auth/token" -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"<비밀번호>"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')

curl -sk -H "Authorization: Bearer $TOKEN" "https://$H/airflow/api/v2/dags?limit=10"
curl -sk -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -X POST "https://$H/airflow/api/v2/dags/example_nifi_nipyapi/dagRuns" \
  -d '{"logical_date": null, "conf": {"action": "status"}}'
```

Ingress 동작 확인(VM 안에서, 보안 그룹과 무관):

```bash
H=<퍼블릭 IP>
curl -sk -o /dev/null -w '%{http_code}\n' --resolve $H:443:127.0.0.1 https://$H/airflow/                       # 200
curl -sk --resolve $H:443:127.0.0.1 https://$H/airflow/api/v2/monitor/health
```

#### TLS 인증서 (선택)

Traefik 기본 인증서 대신 자기 인증서를 쓰려면 Secret을 만들고 Ingress의 `tls`에 지정합니다.

```bash
sudo k3s kubectl -n airflow create secret tls airflow-tls --cert=fullchain.pem --key=privkey.pem
sudo k3s kubectl -n airflow patch ingress airflow --type=json \
  -p='[{"op":"add","path":"/spec/tls","value":[{"hosts":["airflow.example.com"],"secretName":"airflow-tls"}]},
       {"op":"add","path":"/spec/rules/0/host","value":"airflow.example.com"}]'
```

`deploy.sh`를 다시 실행하면 매니페스트로 되돌아가므로, 계속 쓰려면 `manifests/airflow-ingress.yaml`에 같은 내용을 넣으세요.

### MCP 서버 접속

MCP 서버 자체에는 인증이 없고 Airflow 사용자 `mcp`(기본 Admin)의 권한으로 동작합니다. 그래서 기본값으로는 외부에 열지 않습니다.

#### 1) port-forward + SSH 터널 (기본, 권장)

```bash
# VM
sudo k3s kubectl -n airflow port-forward svc/airflow-mcp 8000:8000
# 작업 PC
ssh -N -L 8000:localhost:8000 ec2-user@<VM IP>
```

이제 작업 PC에서 MCP 주소는 `http://localhost:8000/mcp`(Streamable HTTP)입니다.

```bash
# Claude Code
claude mcp add --transport http airflow http://localhost:8000/mcp
```

Claude Desktop / Cursor 등 설정 파일 방식(`mcpServers`):

```json
{
  "mcpServers": {
    "airflow": { "command": "npx", "args": ["-y", "mcp-remote", "http://localhost:8000/mcp"] }
  }
}
```

#### 2) Ingress + Basic auth (원격 채팅 앱용, 선택)

```bash
MCP_INGRESS=1 KUBECTL="sudo k3s kubectl" ./scripts/deploy.sh       # Ansible: airflow_mcp_ingress: true
# 비밀번호 (자동 생성, Secret에 보관)
sudo k3s kubectl -n airflow get secret airflow-mcp-basic-auth -o jsonpath='{.data.password}' | base64 -d; echo
```

- MCP 주소: `https://<퍼블릭 IP>/airflow-mcp/mcp`
- 인증 헤더: `Authorization: Basic <base64("mcp:<비밀번호>")>`. 헤더 값은 `printf 'mcp:<비밀번호>' | base64`로 만듭니다.

Traefik이 Basic auth를 검사하고(`removeHeader`로 MCP 서버에는 넘기지 않음), `/airflow-mcp` 접두사를 떼어 사이드카로 보냅니다.

```bash
# 동작 확인
curl -sk -u "mcp:<비밀번호>" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"1"}}}' \
  https://<퍼블릭 IP>/airflow-mcp/mcp
```

채팅 앱 등록 예시:

| 클라이언트 | 등록 방법 |
|---|---|
| Claude Code | `claude mcp add --transport http airflow https://<IP>/airflow-mcp/mcp --header "Authorization: Basic <base64>"` |
| Open WebUI | 관리자 설정 > 외부 도구(External Tools) > 추가: 유형 **MCP (Streamable HTTP)**, URL `https://<IP>/airflow-mcp/mcp`, 인증 없음 + 헤더 `Authorization: Basic <base64>` (헤더를 넣을 수 없는 버전이면 같은 네트워크에서 `http://airflow-mcp.airflow.svc.cluster.local:8000/mcp`나 port-forward 주소 사용) |
| Claude Desktop 등 | `npx -y mcp-remote https://<IP>/airflow-mcp/mcp --header "Authorization: Basic <base64>"` |

자체 서명 인증서를 쓰는 동안에는 Node 기반 클라이언트가 TLS 오류를 낼 수 있습니다. 신뢰할 수 있는 인증서(위 "TLS 인증서")를 쓰거나 port-forward 방식을 쓰세요.
같은 k3s 클러스터 안의 앱(예: k3s에 띄운 Open WebUI)은 Ingress 없이 `http://airflow-mcp.airflow.svc.cluster.local:8000/mcp`로 접근합니다.

## DB 커넥터 (연동 드라이버)

Airflow 이미지(`images/airflow/requirements.txt`)에 들어 있는 드라이버와 Airflow provider입니다. 모든 버전은 Airflow 3.4.0 공식
constraints와 호환되며 `verify.sh`가 import를 확인합니다.

| DB | Python 드라이버 (버전) | Airflow provider (hook) | conn_type | 커넥션 URI 예시 |
|---|---|---|---|---|
| PostgreSQL / **WarehousePG**, Greenplum, EDB | `psycopg2-binary` 2.9.13, `psycopg` 3.3.6 | postgres 7.1.1 (`PostgresHook`) | `postgres` | `postgresql://gpadmin:pw@whpg-cdw:5432/warehouse` |
| MySQL / MariaDB | `mysqlclient` 2.3.0, `PyMySQL` 1.1.3 | mysql 6.7.1 (`MySqlHook`, mysqlclient 사용) | `mysql` | `mysql://user:pw@mysql:3306/appdb` |
| Oracle | `oracledb` 26.1.0 (thin 모드, Instant Client 불필요) | oracle 4.7.1 (`OracleHook`) | `oracle` | `oracle://scott:pw@oracle:1521/?service_name=ORCLPDB1` |
| SQL Server | `pymssql` 2.4.6 | microsoft-mssql 4.7.2 (`MsSqlHook`) | `mssql` | `mssql://sa:pw@mssql:1433/master` |
| MongoDB | `pymongo` 4.19.0 | mongo 5.5.1 (`MongoHook`) | `mongo` | `mongo://user:pw@mongo:27017/admin?authSource=admin` |
| ClickHouse | `clickhouse-connect` 1.11.0 (HTTP 8123), `clickhouse-driver` 0.2.11 (native 9000) | 없음: 드라이버 직접 사용 | `generic` | `generic://default:pw@clickhouse:8123/default` |
| IBM Db2 | `ibm_db` 3.3.0 (CLI 드라이버 포함, x86_64) | 없음: 드라이버 직접 사용 | `generic` | `generic://db2inst1:pw@db2:50000/SAMPLE` |
| Redis | `redis` 6.4.0 | redis 4.7.1 (`RedisHook`) | `redis` | `redis://:pw@redis:6379/0` |
| ODBC 일반 | `pyodbc` 5.3.0 | odbc 4.13.1 (`OdbcHook`) | `odbc` | ODBC 드라이버(예: msodbcsql18)는 이미지에 없으므로 필요하면 Dockerfile에 추가 |
| 공통 | `SQLAlchemy` 2.0.55 | common-sql 2.4.0 (`SQLExecuteQueryOperator`) | | `postgres`·`mysql`·`oracle`·`mssql`·`odbc` 커넥션에 사용 |
| NiFi | `nipyapi` 1.9.0 | (http 6.3.0) | `http` | `nifi_default` 자동 생성(아래) |

커넥터를 추가하려면 `images/airflow/requirements.txt`에 넣고 `ONLY=airflow ./scripts/build-on-vm.sh` 후
`sudo k3s kubectl -n airflow rollout restart deploy/airflow` 합니다. 빌드는 constraints 파일을 쓰므로 Airflow와 충돌하는 버전은 빌드 단계에서 실패합니다.

### 커넥션 만들기

자동으로 만들어지는 커넥션:

| conn_id | 내용 |
|---|---|
| `airflow_metadb` | Airflow 메타데이터 PostgreSQL (예제 DAG용, Secret `airflow-env`의 `AIRFLOW_CONN_AIRFLOW_METADB`) |
| `nifi_default` | namespace `nifi`에 Secret `nifi-credentials`가 있으면 `https://nifi.nifi.svc.cluster.local:8443`, 단일 사용자 로그인 |

환경 변수로 만든 커넥션은 UI/API 목록에는 보이지 않지만 DAG에서는 쓸 수 있습니다.

직접 만드는 방법(셋 중 편한 것):

```bash
# 1) CLI (scheduler 컨테이너)
sudo k3s kubectl -n airflow exec deploy/airflow -c scheduler -- \
  airflow connections add whpg --conn-uri 'postgresql://gpadmin:<pw>@<whpg-host>:5432/warehouse'

# 2) UI: Admin > Connections > +

# 3) MCP (채팅): "Airflow에 conn_id whpg, postgres 타입, host ... 로 커넥션을 만들어줘"  → create_connection 도구
```

같은 VPC의 WarehousePG([whpg7-deploy](https://github.com/edb-korea/whpg7-deploy))는 코디네이터(cdw)의 사설 IP나 호스트명과 포트 5432로 연결합니다.
Pod에서 VM 바깥 호스트명을 풀 수 없으면 IP를 쓰세요.

### DAG에서 쓰는 예

```python
import pendulum
from airflow.sdk import BaseHook, dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False, tags=["db"])
def db_examples():
    # 1) provider 오퍼레이터: postgres / mysql / oracle / mssql 커넥션 모두 같은 방식
    SQLExecuteQueryOperator(task_id="whpg_count", conn_id="whpg",
                            sql="SELECT count(*) FROM public.sales")

    # 2) provider hook
    @task
    def oracle_rows():
        from airflow.providers.oracle.hooks.oracle import OracleHook
        return OracleHook(oracle_conn_id="oracle_default").get_records("SELECT sysdate FROM dual")

    @task
    def mongo_docs():
        from airflow.providers.mongo.hooks.mongo import MongoHook
        return MongoHook(mongo_conn_id="mongo_default").get_conn()["app"]["events"].count_documents({})

    # 3) provider가 없는 DB: 커넥션 정보만 읽어 드라이버 직접 사용
    @task
    def clickhouse_version():
        import clickhouse_connect
        c = BaseHook.get_connection("clickhouse")
        client = clickhouse_connect.get_client(host=c.host, port=c.port or 8123,
                                               username=c.login, password=c.password, database=c.schema)
        return client.query("SELECT version()").result_rows

    @task
    def db2_rows():
        import ibm_db
        c = BaseHook.get_connection("db2")
        conn = ibm_db.connect(f"DATABASE={c.schema};HOSTNAME={c.host};PORT={c.port};PROTOCOL=TCPIP;"
                              f"UID={c.login};PWD={c.password};", "", "")
        stmt = ibm_db.exec_immediate(conn, "SELECT CURRENT DATE FROM SYSIBM.SYSDUMMY1")
        return ibm_db.fetch_tuple(stmt)

    oracle_rows(); mongo_docs(); clickhouse_version(); db2_rows()


db_examples()
```

## NiFi 연동 (nipyapi)

[nipyapi](https://nipyapi.readthedocs.io/)는 NiFi REST API용 Python SDK입니다. 예제 DAG `example_nifi_nipyapi`가 사용법을 보여 줍니다.

```python
import nipyapi
from airflow.sdk import BaseHook

c = BaseHook.get_connection("nifi_default")                      # http, host, port, login, password, schema=https
nipyapi.config.nifi_config.verify_ssl = False                    # NiFi 자체 서명 인증서 (extra {"verify_ssl": true}로 켬)
nipyapi.utils.set_endpoint(f"https://{c.host}:{c.port}/nifi-api", ssl=True, login=True,
                           username=c.login, password=c.password)

nipyapi.system.get_nifi_version_info().ni_fi_version            # '2.11.0'
pg = nipyapi.canvas.get_process_group("EDB_ga4_events_to_WHPG_ods", identifier_type="name", greedy=False)
nipyapi.canvas.schedule_process_group(pg.id, scheduled=True)    # 시작 (False: 정지)
```

예제 DAG 실행(UI의 **Trigger DAG w/ config**, CLI, 또는 MCP `post_dag_run`의 `conf`):

| conf | 동작 |
|---|---|
| `{"action": "status"}` | NiFi 버전, 프로세스 그룹 목록, running/stopped/invalid 수, 대기 FlowFile 수 |
| `{"action": "start", "process_group": "<이름>"}` | 그 프로세스 그룹의 모든 컴포넌트 시작 |
| `{"action": "stop", "process_group": "<이름>"}` | 정지 |

```bash
sudo k3s kubectl -n airflow exec deploy/airflow -c scheduler -- airflow dags unpause example_nifi_nipyapi
sudo k3s kubectl -n airflow exec deploy/airflow -c scheduler -- \
  airflow dags trigger example_nifi_nipyapi -c '{"action":"status"}'
```

이 구성에서 실제 결과: `{'nifi_version': '2.11.0', 'process_groups': ['EDB_all_tables_to_edb_dst_sample', 'EDB_ga4_events_to_WHPG_ods'], 'running': 0, 'stopped': 17, ...}`

다른 곳의 NiFi를 쓰려면 `nifi_default`를 직접 만듭니다:
`airflow connections add nifi_default --conn-type http --conn-host <host> --conn-port 8443 --conn-schema https --conn-login <user> --conn-password <pw>`.
`deploy.sh`를 다시 실행하면 자동 생성 값이 우선합니다. 이를 막으려면 `NIFI_CONNECTION=0`으로 실행하세요.

## 사용 예시

### 예제 DAG

| DAG | 내용 |
|---|---|
| `example_db_connectors` | `driver_versions`: 번들 드라이버 버전 출력, `query_metadata_db`: `PostgresHook`로 메타 DB 조회 후 asset `example_metadata_db_report` 갱신 |
| `example_nifi_nipyapi` | 위 NiFi 연동 |

예제 DAG는 처음에 일시정지 상태입니다(`DAGS_ARE_PAUSED_AT_CREATION`). UI에서 켜거나 `airflow dags unpause <dag_id>`로 켭니다.

### 내 DAG 올리기

DAG 폴더는 PVC `airflow-data`의 `dags/`이고 컨테이너 안 경로는 `/opt/airflow/dags`입니다. dag-processor가 60초마다 읽습니다.

```bash
POD=$(sudo k3s kubectl -n airflow get pod -l app=airflow -o jsonpath='{.items[0].metadata.name}')
sudo k3s kubectl -n airflow cp my_dag.py "$POD":/opt/airflow/dags/my_dag.py -c scheduler
```

`dags/examples/`는 Pod가 시작할 때마다 repo의 `dags/` 내용으로 덮어씁니다. 내 DAG는 그 밖에 두세요.
repo로 관리하려면 `dags/`에 넣고 `deploy.sh`를 다시 실행해도 됩니다(ConfigMap 1MiB 한도).

### MCP로 묻고 시키기 (채팅 예시)

| 요청 | 사용하는 도구 |
|---|---|
| "Airflow 상태 알려줘" | `get_health`, `get_version` |
| "DAG 목록과 일시정지 여부 보여줘" | `fetch_dags` |
| "example_nifi_nipyapi를 action=status로 실행해줘" | `unpause_dag`, `post_dag_run`(`conf`) |
| "방금 실행 결과와 로그 보여줘" | `get_dag_runs`, `list_task_instances`, `get_log`, `get_xcom_entries` |
| "실패한 태스크만 다시 돌려줘" | `clear_dag_run`(`only_failed`), `clear_task_instances` |
| "WarehousePG 커넥션 whpg 만들어줘" | `create_connection` |
| "변수 batch_date를 2026-12-01로 바꿔줘" | `update_variable` |
| "최근 asset 이벤트 보여줘" | `get_datasets`, `get_dataset_events` |

### MCP 도구 호환성 (Airflow 3.4.0)

`scripts/mcp_compat_check.py`로 확인했습니다. 다시 돌리려면 다음을 실행합니다. 예제 DAG를 한 번 실행하고 `mcp_compat_` 이름의 변수, 풀, 커넥션을 만들었다가 지웁니다.

```bash
sudo k3s kubectl -n airflow exec -i deploy/airflow -c mcp -- python - < scripts/mcp_compat_check.py
```

| 구분 | 도구 |
|---|---|
| 원본 그대로 동작 (v1 클라이언트) | `get_version` `get_config` `get_value` `get_plugins` `fetch_dags` `get_dag` `get_dag_details` `get_dag_tasks` `get_tasks` `get_task` `patch_dag` `pause_dag` `unpause_dag` `clear_task_instances` `get_dag_runs` `get_dag_runs_batch` `get_dag_run` `list_task_instances` `get_task_instance` `list_task_instance_tries` `get_xcom_entries` `get_xcom_entry` `get_event_logs` `get_event_log` `get_import_errors` `list_variables` `create_variable` `get_variable` `get_pools` `get_pool` `post_pool` `list_connections` `create_connection` `get_connection` |
| 호환 계층으로 교체해 동작 (v2 직접 호출) | `get_health` `get_providers` `get_dag_stats` `get_dag_source`* `reparse_dag_file`* `set_task_instances_state`* `post_dag_run`* `update_dag_run_state` `set_dag_run_note` `clear_dag_run` `delete_dag_run` `get_upstream_dataset_events` `update_task_instance` `get_log` `update_variable` `delete_variable` `patch_pool` `delete_pool` `update_connection` `delete_connection` `get_datasets` `get_dataset` `get_dataset_events` `create_dataset_event` `get_dataset_queued_events` `get_dag_dataset_queued_events` |
| 정책상 거부 | `test_connection`: Airflow 3는 커넥션 테스트가 기본으로 꺼져 있어 403. 쓰려면 ConfigMap `AIRFLOW__CORE__TEST_CONNECTION: "Enabled"` |
| 교체했지만 live 테스트 안 함 | `delete_dag`(예제 DAG가 지워짐), `delete_dataset_queued_events`, `delete_dag_dataset_queued_event(s)`, `get_dag_dataset_queued_event` |
| 원본 그대로, 테스트 안 함 | `patch_dags`, `get_import_error` |

\* 인자가 바뀐 도구:

- `get_dag_source`와 `reparse_dag_file`은 `file_token` 대신 `dag_id`를 받습니다.
- `set_task_instances_state`는 `dag_id, dag_run_id, task_id, state`를 받습니다.
- `post_dag_run`은 `conf`(dict)를 받고 `execution_date`는 없습니다(v2에서 제거).

Airflow 3의 datasets는 assets입니다. 도구 이름은 `dataset`으로 두었고, 결과는 assets API의 JSON입니다.

## 설정

`deploy.sh` 환경 변수(Ansible 변수는 위 표):

| 변수 | 기본값 | 설명 |
|---|---|---|
| `AIRFLOW_ADMIN_PASSWORD` | 첫 실행에 입력 | `admin` 비밀번호(12자 이상). 이후 실행은 저장된 값 유지, 지정하면 변경 |
| `MCP_ROLE` | `Admin` | `mcp` 사용자 역할. 조회만 허용하려면 `Viewer` |
| `MCP_READ_ONLY` | `0` | `1`: 조회 도구만 노출 |
| `INGRESS` | `1` | `0`: Ingress 적용 안 함 |
| `AIRFLOW_PUBLIC_HOST` | EC2 퍼블릭 IPv4 | `base_url`에 쓸 IP/도메인 |
| `MCP_INGRESS` / `MCP_INGRESS_USER` / `MCP_INGRESS_PASSWORD` | `0` / `mcp` / 자동 | MCP Ingress |
| `NIFI_CONNECTION` | `auto` | `0`: `nifi_default` 만들지 않음 |
| `AIRFLOW_IMAGE` / `MCP_IMAGE` | `airflow-mcp:3.4.0` / `airflow-mcp-server:0.2.11` | 이미지 이름 |
| `ROLLOUT_TIMEOUT` | `15m` | 기동 대기 시간 |

Airflow 설정은 `manifests/airflow.yaml`의 ConfigMap `airflow-config`(`AIRFLOW__섹션__키`)에서 바꿉니다. 예:

- 병렬도: `AIRFLOW__CORE__PARALLELISM`
- 커넥션 테스트: `AIRFLOW__CORE__TEST_CONNECTION`
- API 워커 수: `AIRFLOW__API__WORKERS`

`deploy.sh`를 다시 실행하면 바뀐 경우에만 Pod가 재시작됩니다.

## 배포 상태 확인

```bash
K="sudo k3s kubectl"
$K -n airflow get pods,svc,ingress,pvc
$K -n airflow get pod -l app=airflow -o jsonpath='{range .items[*].status.containerStatuses[*]}{.name}{"\t"}{.ready}{"\t"}{.restartCount}{"\n"}{end}'
$K -n airflow logs deploy/airflow -c airflow-init        # DB 마이그레이션, 사용자 생성
$K -n airflow logs deploy/airflow -c scheduler --tail=50
$K -n airflow logs deploy/airflow -c mcp --tail=50       # JWT 발급, 호환 계층 로그
./scripts/verify.sh                                      # KUBECTL="sudo k3s kubectl"
```

## 운영

- **이미지 다시 빌드**: `./scripts/build-on-vm.sh`(또는 `ONLY=airflow|mcp`). 그다음 `sudo k3s kubectl -n airflow rollout restart deploy/airflow`. 태그가 같으면 실행 중인 Pod는 새 이미지를 쓰지 않습니다. Ansible은 `airflow_rebuild_images: true`.
- **비밀번호 변경**: `AIRFLOW_ADMIN_PASSWORD=<새 비밀번호> ./scripts/deploy.sh`. init 컨테이너가 재시작 때 비밀번호를 다시 설정합니다.
- **데이터**:
  - 메타 DB는 PVC `airflow-postgres-data`(5Gi)에 있습니다.
  - DAG와 로그는 PVC `airflow-data`(10Gi)에 있습니다.
  - Fernet key는 Secret `airflow-env`에 있습니다. 잃으면 저장된 커넥션 비밀번호를 풀 수 없으니 백업하세요.
- **삭제**: `./scripts/uninstall.sh`는 배포만 지우고 PVC와 Secret을 남깁니다. `--purge`는 namespace째로 모두 지웁니다.

## 문제 해결

| 증상 | 원인과 조치 |
|---|---|
| `ErrImagePull` / `ImagePullBackOff` | 이미지가 containerd에 없음. `./scripts/build-on-vm.sh` 후 `sudo k3s ctr images ls \| grep airflow-mcp` |
| 빌드 중 constraints 404 | `AIRFLOW_VERSION`에 맞는 constraints 파일이 없음(존재하는 릴리스인지 확인). GitHub raw 접근이 막혔는지 확인 |
| `sudo: k3s: command not found` | sudo `secure_path`에 `/usr/local/bin`이 없음. `sudo /usr/local/bin/k3s kubectl ...` |
| `airflow-init`가 오래 대기 | PostgreSQL 기동 대기 중. `kubectl -n airflow logs deploy/airflow-postgres` |
| `mcp` 로그에 `Airflow rejected the MCP user` | Secret `airflow-users`와 실제 사용자 비밀번호 불일치. `deploy.sh` 재실행(init이 재설정) |
| MCP 도구가 401 | 토큰 만료. 런처가 30분마다 갱신하며 `[api_auth] jwt_expiration_time`(기본 24시간)보다 짧아야 함 |
| `https://<IP>/airflow` 시간 초과 | 보안 그룹 443 미개방. VM에서 `--resolve` 확인이 200이면 Ingress는 정상 |
| `/airflow` 404 (Traefik) | Ingress 없음(`INGRESS=0`이었거나 Traefik 비활성). `kubectl -n airflow get ingress` |
| 로그인 후 `http://`로 이동 | 오래된 매니페스트. api-server의 `--proxy-headers`와 `FORWARDED_ALLOW_IPS`가 있는지 확인 |
| DAG가 안 보임 | 60초 대기. `airflow dags list-import-errors`(scheduler 컨테이너)나 MCP `get_import_errors` |
| `nifi_default` 태스크가 SSL/401 오류 | NiFi Secret 변경 후 `deploy.sh` 재실행. 외부 NiFi면 커넥션 host/port/schema 확인 |
| `test_connection` 403 | Airflow 3 기본 정책. `AIRFLOW__CORE__TEST_CONNECTION: "Enabled"` |
| 태스크 OOMKilled | LocalExecutor라 태스크가 scheduler 컨테이너(한도 3Gi)에서 실행됨. 매니페스트의 한도를 올리세요 |

## 보안 주의

- **MCP 서버에는 인증이 없습니다.** 이 서버는 `mcp` 사용자(기본 Admin)의 권한으로 DAG 실행, 커넥션 생성·삭제를 할 수 있습니다.
  - 기본값은 ClusterIP라서 port-forward로만 접근합니다.
  - `MCP_INGRESS=1`을 켤 때는 다음을 함께 하세요.
    - 보안 그룹 소스를 제한합니다.
    - 비밀번호를 길게 정합니다.
    - 필요하면 `MCP_ROLE=Viewer` 또는 `MCP_READ_ONLY=1`로 권한을 줄입니다.
- `get_connection`/`list_connections` 결과에는 커넥션 비밀번호가 포함될 수 있습니다. 채팅 기록에 남는다는 점을 고려하세요.
- UI가 인터넷에 열리므로 `admin` 비밀번호를 충분히 길게 정하세요.
- 비밀번호와 키는 k3s Secret에만 저장되고 이 repo에는 없습니다.
  - 스크립트는 값을 명령줄 인자로 넘기지 않습니다. 권한 600인 임시 파일을 쓰고 바로 지웁니다.
  - Ansible의 `deploy.sh` 단계는 `no_log`입니다.
- `.gitignore`가 `ansible/inventory.yml`, `ansible/group_vars/*/vault.yml`, `.env`를 제외합니다. vault 파일은 `ansible-vault encrypt`로 암호화하세요.

## 파일 구성

| 경로 | 역할 |
|---|---|
| `images/airflow/` | Airflow 3.4.0 이미지: `Dockerfile`, `requirements.txt`(DB 커넥터, providers, nipyapi) |
| `images/mcp/` | MCP 사이드카 이미지: `Dockerfile`, `airflow3_launcher.py`(JWT, 경로), `airflow3_compat.py`(API v2 호환 도구) |
| `manifests/airflow.yaml` | Namespace, PVC 2개, PostgreSQL, ConfigMap, Deployment(init + 4개 Airflow 컨테이너 + MCP), Service 2개 |
| `manifests/airflow-ingress.yaml` | Traefik Ingress `/airflow`, HTTP→HTTPS 리다이렉트 |
| `manifests/airflow-mcp-ingress.yaml` | (선택) MCP Ingress `/airflow-mcp`, Basic auth, 접두사 제거 |
| `dags/` | 예제 DAG (`example_db_connectors.py`, `example_nifi_nipyapi.py`) |
| `ansible/` | `site.yml`, 역할 `airflow_k3s`, 인벤토리와 vault 예시 |
| `scripts/bootstrap-on-vm.sh` | 빌드 + 배포 + 검증 한 번에 |
| `scripts/build-on-vm.sh` | 두 이미지 빌드(Docker/Podman)와 k3s containerd 임포트 |
| `scripts/deploy.sh` | namespace, Secret, 예제 DAG ConfigMap, 매니페스트, Ingress 적용과 기동 대기 |
| `scripts/verify.sh` | 컨테이너, health, MCP 호출, 커넥터 import, 커넥션 확인 |
| `scripts/mcp_compat_check.py` | MCP 도구 호환성 live 테스트 |
| `scripts/uninstall.sh` | 삭제 (`--purge`는 데이터까지) |

## 라이선스

Apache License 2.0.

- Apache Airflow는 Apache Software Foundation의 프로젝트입니다.
- MCP 서버 [mcp-server-apache-airflow](https://github.com/yangkyeongmo/mcp-server-apache-airflow)는 MIT 라이선스입니다.
- nipyapi는 Apache-2.0입니다.
- 각 DB 드라이버는 각자의 라이선스를 따릅니다. 예를 들어 `ibm_db`의 IBM CLI 드라이버, `oracledb`의 Oracle 조건이 있습니다.
