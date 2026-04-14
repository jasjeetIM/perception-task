# DL Streamer — Deployment Guide

Operational reference for the Docker Compose-based deployment of the DL Streamer microservices stack.

---

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │              dlstreamer-net (bridge)         │
                        │                                             │
  Host                  │                                             │
  :8080 ──────────────► │  tasking-api :8080                         │
                        │       │                                     │
                        │       │ depends_on (healthy)                │
                        │       ▼                                     │
                        │  pipeline-server :8080                      │
                        │  (volumes: /videos, /models)                │
                        │       │                                     │
                        │       │ depends_on (healthy)                │
                        │       ▼                                     │
                        │  reasoning-service :8081                    │
                        │       │                                     │
                        │       │ depends_on (healthy)                │
                        │       ▼                                     │
                        │  postgres-writer :8082                      │
                        │  (env_file: .env, volumes: /certs)          │
                        │       │                                     │
                        │       │ depends_on (healthy)                │
                        │       ▼                                     │
                        │  postgres :5432  (SSL on, pgdata volume)    │
                        │                                             │
                        └─────────────────────────────────────────────┘
```

All inter-service communication stays inside the Docker bridge network. Only `tasking-api` is exposed to the host on port 8080.

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) 24+
- [Docker Compose](https://docs.docker.com/compose/install/) v2.20+ (bundled with Docker Desktop)
- OpenVINO model files placed under `models/`

### Download the detection model

Install the OpenVINO Model Downloader (part of the `openvino-dev` package) and run:

```bash
pip install openvino-dev[onnx]

omz_downloader \
  --name person-vehicle-bike-detection-crossroad-0078 \
  --output_dir models/
```

The downloader places the `.xml` and `.bin` files under
`models/intel/person-vehicle-bike-detection-crossroad-0078/`.
The `pipeline-server` container mounts `./models` at `/models`.

---

## SSL Certificate Setup

Mutual-TLS between `postgres-writer` and PostgreSQL requires certificates in `postgres/ssl/`.
See [postgres/ssl/README.md](postgres/ssl/README.md) for generation instructions.

Required files (all excluded from version control):

```
postgres/ssl/ca.crt
postgres/ssl/server.crt
postgres/ssl/server.key
postgres/ssl/client.crt
postgres/ssl/client.key
```

---

## Secure Baseline

The reporting path now uses a stricter, row-level contract:

- `tasking-api`, `pipeline-server`, and `reasoning-service` now persist their stage outputs through the unified `postgres-writer` batch API using `{tenant_id, principal_name, task, artifacts[], reports[]}`.
- `pipeline_artifacts` stores stage-by-stage artifacts from task creation, pipeline execution, and reasoning/filtering.
- `reasoning-service` still emits one final row per accepted detection in `object_reports`.
- `postgres` runs with TLS enabled through mounted [postgres/postgresql.conf](postgres/postgresql.conf) and [postgres/pg_hba.conf](postgres/pg_hba.conf), and only accepts `hostssl` certificate-authenticated connections for the `writer` role.
- `postgres-writer` connects with `sslmode=verify-full`, `sslcert`, `sslkey`, and `sslrootcert`, so the server certificate must validate for hostname `postgres`.
- `pipeline_artifacts` and `object_reports` are both protected by row-level security and `BEFORE INSERT` triggers that enforce tenant, principal, task, and source constraints server-side.
- Sensitive summary text is stored encrypted with `pgcrypto`; the writer only passes plaintext long enough for the database to encrypt it inside the transaction.
- The writer sets `app.tenant_id`, `app.principal_name`, and `app.encryption_key` at transaction start so RLS and policy logic can rely on trusted session context.

This keeps the end-to-end flow intact while moving policy enforcement into PostgreSQL instead of relying only on application code.

---

## Environment Configuration

Copy the committed template and adjust values for your environment:

```bash
cp .env .env.local   # keep .env.local out of git (already in .gitignore)
```

`.env` ships with safe development defaults:

| Variable          | Default value                                           |
|-------------------|---------------------------------------------------------|
| `POSTGRES_DB`     | `reports`                                               |
| `POSTGRES_USER`   | `postgres`                                              |
| `POSTGRES_PASSWORD` | `changeme_in_prod`                                    |
| `POSTGRES_DSN`    | `postgresql://writer:changeme_in_prod@postgres:5432/reports` |
| `REPORT_ENCRYPTION_KEY` | `dev-only-change-me`                             |

**Change `POSTGRES_PASSWORD`, `POSTGRES_DSN`, and `REPORT_ENCRYPTION_KEY` before any non-local deployment.**

---

## Running the Stack

```bash
docker compose up --build
```

All services start in dependency order. `tasking-api` becomes reachable only after every downstream service passes its health check.

To run in the background:

```bash
docker compose up --build -d
docker compose logs -f   # stream logs
```

To stop and remove containers (data volume is preserved):

```bash
docker compose down
```

To also remove the persistent database volume:

```bash
docker compose down -v
```

---

## Submitting a Task

```bash
curl -X POST http://localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  --data @samples/task-requests/person-bicycle-car-detection.json
```

The API forwards the request to `pipeline-server`, which runs the OpenVINO inference pipeline and persists detection results via `reasoning-service` → `postgres-writer` → PostgreSQL.
The full run now also persists stage artifacts from `tasking-api`, the DL Streamer bridge inside `pipeline-server`, and `reasoning-service`, so the database contains both the final reports and the intermediate pipeline outputs.

There is one ready-to-curl JSON body per video under `samples/task-requests/`.
For the full list of per-video curl commands, see [samples/task-requests/README.md](samples/task-requests/README.md).

To submit one multi-video task built from all sample request files and wait for that single task to finish:

```bash
./scripts/submit_all_videos.sh
```

The script unions the `videos` and `categories` from all `samples/task-requests/*.json` files, submits one task, and lets `tasking-api` process the videos sequentially under that shared task id. Override `BASE_URL`, `REQUEST_DIR`, or `POLL_INTERVAL_SECONDS` if needed.

---

## Checking Results

For admin inspection inside the database container:

```bash
docker compose exec postgres psql -U postgres -d reports
```

To inspect the secure row store:

```sql
SELECT
    tenant_id,
    task_id,
    source_video,
    object_class,
    confidence,
    encode(summary_text_encrypted, 'base64') AS summary_text_encrypted,
    created_at
FROM object_reports
ORDER BY created_at DESC
LIMIT 50;
```

To inspect the stage-by-stage artifact trail:

```sql
SELECT
    producer_service,
    stage_name,
    artifact_type,
    frame_number,
    occurred_at
FROM pipeline_artifacts
WHERE task_id = '<task-id>'
ORDER BY occurred_at ASC, created_at ASC;
```

## Verifying The Secure Baseline

Use the writer container to prove TLS and certificate-authenticated connectivity:

```bash
docker compose exec postgres-writer python - <<'PY'
import asyncio
import os
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg

base = os.environ["POSTGRES_DSN"]
parts = urlsplit(base)
query = dict(parse_qsl(parts.query, keep_blank_values=True))
query.update({
    "sslmode": "verify-full",
    "sslcert": "/certs/client.crt",
    "sslkey": "/certs/client.key",
    "sslrootcert": "/certs/ca.crt",
})
dsn = urlunsplit(parts._replace(query=urlencode(query)))

async def main():
    conn = await asyncpg.connect(dsn=dsn)
    row = await conn.fetchrow("SELECT ssl, client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
    print(dict(row))
    await conn.close()

asyncio.run(main())
PY
```

Useful checks after a successful end-to-end run:

- TLS and cert auth: `SELECT ssl, client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid();`
- Stage artifacts: `SELECT producer_service, stage_name, count(*) FROM pipeline_artifacts GROUP BY 1, 2 ORDER BY 1, 2;`
- Valid inserts: `SELECT count(*) FROM object_reports WHERE task_id = '<task-id>';`
- Encrypted summaries: `SELECT encode(summary_text_encrypted, 'base64') FROM object_reports LIMIT 5;`
- Task baseline: `SELECT * FROM task_runs WHERE task_id = 'task-fixture-001';`

For a reusable set of SQL checks, see [postgres/verify_secure_baseline.sql](postgres/verify_secure_baseline.sql).

---
