# Phase 4: Workflow Orchestration with Kestra

## Overview

Phase 4 adds a production-grade orchestration layer on top of the existing PostgreSQL pipeline.  
**Kestra** (open-source, YAML-native) schedules and coordinates three pipeline tasks every night at 02:00, running each task inside its own isolated Docker container on the shared `lol_network`.

---

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │              lol_network (Docker bridge)     │
                        │                                             │
                        │   ┌──────────────┐     ┌───────────────┐  │
                        │   │  lol_kestra  │────▶│  lol_postgres │  │
                        │   │  port 8085   │     │  port 5432    │  │
                        │   └──────┬───────┘     └───────────────┘  │
                        │          │ /var/run/docker.sock             │
                        │          ▼                                  │
                        │   ┌──────────────────────────────┐         │
                        │   │    Host Docker Daemon        │         │
                        │   │  spawns sibling containers   │         │
                        │   │  (lol-pipeline-python:latest)│         │
                        │   └──────────────────────────────┘         │
                        └─────────────────────────────────────────────┘
```

**Key components:**

| Component | Container | Image | Port |
|---|---|---|---|
| Orchestrator | `lol_kestra` | `kestra/kestra:latest-slim` | 8085 |
| Database | `lol_postgres` | `postgres:16` | 5432 |
| Pipeline Runner | _(spawned per task)_ | `lol-pipeline-python:latest` | — |
| DB Admin UI | `lol_pgadmin` | `dpage/pgadmin4` | 5050 |

---

## Task Sequence & Flow Definition

**Flow:** `lol.telemetry / main_pipeline`  
**File:** `flows/main_pipeline.yaml`

```
ingest_raw_data  ──▶  clean_and_load  ──▶  run_quality_checks
     (1)                   (2)                    (3)
  Python CMD            Python CMD             JDBC SQL
  ~25 s                  ~15 s                  ~5 s

                 (on any failure)
                        │
                        ▼
               log_pipeline_failure
                  (error handler)
```

### Task 1 — `ingest_raw_data`
- **Plugin:** `io.kestra.plugin.scripts.python.Commands`
- **Runner:** Docker (`lol-pipeline-python:latest`, pull policy `NEVER`)
- **Network:** `lol_network` — allows hostname `postgres` to resolve to `lol_postgres`
- **Script:** `python /app/scripts/ingest_data.py`
- **Effect:** Loads 5 CSV files into `raw.full_data_100` using **TRUNCATE + COPY** for idempotency

### Task 2 — `clean_and_load`
- **Plugin:** `io.kestra.plugin.scripts.python.Commands`
- **Same runner config** as Task 1
- **Script:** `python /app/scripts/clean_and_load.py [--test-fail]`
- **Effect:** Cleans raw data → `public.matches`, `public.team_stats`, `public.objectives_control`
- **Failure simulation:** When input `simulate_failure=true`, adds `--test-fail` flag which injects `total_gold=-9999`, triggers quality guard, exits with code 1

### Task 3 — `run_quality_checks`
- **Plugin:** `io.kestra.plugin.jdbc.postgresql.Queries`
- **Connection:** `jdbc:postgresql://postgres:5432/lol_analytics`
- **Effect:** Re-creates `vw_data_quality_report`, runs 9 data-quality assertions via `RAISE EXCEPTION`, returns full report with `fetchType: FETCH`

### Error Handler — `log_pipeline_failure`
- **Plugin:** `io.kestra.plugin.core.log.Log`
- **Trigger:** Fires if **any** task above fails (Kestra `errors:` block)
- **Level:** ERROR
- **Effect:** Logs pipeline failure with execution context for observability

---

## Schedule

```yaml
triggers:
  - id: nightly_cron
    type: io.kestra.plugin.core.trigger.Schedule
    cron: "0 2 * * *"
```

- Runs every night at **02:00 UTC**
- Kestra evaluates the cron against UTC — adjust if your DB server is in a different timezone

---

## Idempotency Strategy

> Re-running the pipeline any number of times must produce the same DB state.

| Table | Strategy |
|---|---|
| `raw.full_data_100` | **TRUNCATE + COPY** — truncates the existing table before bulk-inserting CSV rows; avoids doubling |
| `public.matches` | Upsert / TRUNCATE + bulk insert in `clean_and_load.py` |
| `public.team_stats` | Same |
| `public.objectives_control` | Same |

**Why not `DROP TABLE`?**  
`vw_data_quality_report` is a view that depends on `raw.full_data_100`.  
`DROP TABLE` raises `cannot drop table … because other objects depend on it`.  
TRUNCATE avoids this because it empties the data without altering the table definition or its dependents.

---

## Docker Networking

All services share `lol_network` (a user-defined Docker bridge network with explicit name `lol_network`).

Inside that network:
- Containers resolve each other by **service name** / `container_name`
- Pipeline containers connect to PostgreSQL via `postgres:5432` (the `container_name` of `lol_postgres`)
- No host-port mapping is needed for inter-container communication

**`/var/run/docker.sock` mount:**  
Kestra's Docker task runner needs to spawn sibling containers on the host Docker daemon.  
Mounting the socket lets Kestra call `docker run …` from inside the `lol_kestra` container, which creates a new container on the **host** Docker engine — thus on the same `lol_network` as `lol_postgres`.

---

## Configuration Highlights

### Authentication
Kestra ≥ 1.0 enforces basic auth unconditionally:
```yaml
kestra:
  security:
    basic-auth:
      enabled: true
      username: admin@kestra.io   # must be email format
      password: Admin1234!        # 8+ chars, upper + lower + digit
```

### Secrets (env-based)
Credentials are **never hardcoded** in flow YAML.  
They are passed as environment variables into `lol_kestra`:

```yaml
# docker-compose.yml (kestra service)
ENV_POSTGRES_USER: ${POSTGRES_USER}
ENV_POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
ENV_POSTGRES_DB: ${POSTGRES_DB}
```

Flow YAML references them via Kestra's `{{ envs.* }}` namespace:
```yaml
env:
  POSTGRES_USER: "{{ envs.postgres_user }}"
  POSTGRES_PASSWORD: "{{ envs.postgres_password }}"
  POSTGRES_DB: "{{ envs.postgres_db }}"
```

### Volume-enabled Docker runner
```yaml
kestra:
  plugins:
    configurations:
      - type: io.kestra.plugin.scripts.runner.docker.Docker
        values:
          volume-enabled: true
```
Required to allow Kestra to mount working-directory volumes into task containers.

---

## Demo Results

| Demo | Execution ID | Result | Duration |
|---|---|---|---|
| **1 — Green Run** | `2ieVgYqxF4VS6HNo1pZKXf` | ✅ All 3 tasks GREEN | ~1m 33s |
| **2 — Idempotency** | `6akf5bjJyAZBpd2Gkp3v81` | ✅ All 3 tasks GREEN, row counts unchanged | ~1m 30s |
| **3 — Failure Handling** | `4Sp8mRnSE57sjk4NGb4X7m` | ✅ `clean_and_load` RED, `run_quality_checks` SKIPPED, error handler GREEN | ~30s |

### Row Counts After Demo 1 & 2

| Table | Rows |
|---|---|
| `public.matches` | 61,893 |
| `public.team_stats` | 618,930 |
| `public.objectives_control` | 618,930 |

---

## Files Added / Modified in Phase 4

| File | Change |
|---|---|
| `docker-compose.yml` | Added `kestra` service, `kestra_storage` / `kestra_plugins` volumes, `lol_network` explicit name |
| `Dockerfile` | Added `COPY data/ /app/data/` so CSV files are baked into image |
| `scripts/ingest_data.py` | Fixed `load_raw_csv_to_postgres` — TRUNCATE+COPY pattern for idempotency |
| `flows/main_pipeline.yaml` | New Kestra flow — 3 tasks + error handler + nightly trigger |
| `docs/phase4_notes.md` | This file |
