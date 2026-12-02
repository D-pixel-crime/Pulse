# Pulse

Pulse is a lightweight, demo-grade API uptime monitor written in Go and backed by PostgreSQL (Supabase). It periodically checks HTTP/HTTPS endpoints, records response status and latency, evaluates health state transitions, and exposes a REST API for tenant-scoped monitor management and uptime statistics.

## Features

- **Independent API and Worker Services**: Runs as two separate Go executables (`pulse-api` and `pulse-worker`) that share PostgreSQL and operate independently without requiring each other to be running.
- **API Uptime Monitoring**: Periodic HTTP/HTTPS checks with status transitions (`UNKNOWN`, `UP`, and `DOWN` after 3 consecutive failures).
- **Per-Client API-Key Authentication**: Administrator-provisioned client API keys (`pulse_<key-uuid>_<secret>`, stored as SHA-256 hashes) with tenant-isolated monitor CRUD, history, and stats, plus key revocation.
- **Monitor History & Statistics**: Recent check history and sliding-window availability and average latency metrics (with 90-day background check retention).
- **PostgreSQL-Backed Scheduling & Coordination**: Multi-worker due-monitor claiming via `SELECT ... FOR UPDATE SKIP LOCKED`, expiring leases, and claim-token fencing.
- **Bounded Worker Pool**: Fixed-size goroutine pool and bounded in-memory work channel sized to `WORKER_COUNT`, with in-flight deduplication.
- **Basic SSRF Protections**: Scheme validation, credential rejection, proxy/redirect disabling, and dial-path DNS/IP filtering against loopback, private, link-local, multicast, and reserved ranges.

## Tech Stack

- **Go** (standard library `net/http`, `log/slog`, `crypto/rand`, `crypto/sha256`)
- **PostgreSQL / Supabase**
- **pgx/v5** (`pgxpool`)
- **Docker / Docker Compose**

## Architecture

Pulse is split into two independently deployable Go services that share the same PostgreSQL database:

1. **Pulse API Service (`cmd/pulse-api`)**:
   - Exclusively serves HTTP requests (`/healthz`, `/readyz`, `/api/v1/admin/*`, and `/api/v1/*`).
   - Enforces admin and per-client API-key authentication, tenant isolation, monitor CRUD, check history retrieval, and uptime statistics queries.
   - Does **not** run the scheduler ticker, worker pool, outbound target checks, or retention cleanup.
2. **Pulse Worker Service (`cmd/pulse-worker`)**:
   - Exclusively runs background monitoring: the 1-second scheduler ticker, bounded in-memory work channel, fixed-size worker pool (`WORKER_COUNT`), SSRF-safe outbound HTTP checker, transactional result persistence, and daily 90-day check retention loop.
   - Does **not** initialize or expose the HTTP API server.

PostgreSQL is the single source of truth shared by both services:
- Both services open their own `pgxpool` connection pools directly to PostgreSQL (capped per process by `DB_MAX_CONNS`).
- The API service reads and writes `clients`, `api_keys`, `monitors`, and reads `check_results`.
- Worker processes coordinate due-monitor execution globally across all clients using row-level claims (`SELECT ... FOR UPDATE SKIP LOCKED`), expiring leases, and claim-token fencing. Outbound HTTP checks execute outside database transactions, and results commit atomically with schedule updates.
- Neither service depends on the other to start or operate:
  - Stopping the `worker` service stops background health checks and retention cleanup, while the `api` service continues serving monitor management, history, and stats requests normally.
  - Stopping the `api` service stops HTTP API access, while running `worker` processes continue claiming due monitors, executing checks, persisting results, and running retention cleanup.

Each worker instance maintains its own bounded in-memory work channel and worker pool (`WORKER_COUNT`). The in-memory queue is **not durable** and does not survive process restarts; if a worker stops or its queue is full, claims are released or expire so monitors remain eligible for future checks. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for full details.

## Prerequisites

- **Go**: Version `1.27.3` (or compatible Go 1.27+ as specified in [go.mod](go.mod))
- **Docker**: Docker Engine / Docker Compose
- **Supabase**: A PostgreSQL database reachable via Supabase's IPv4-compatible shared Session Pooler (port `5432`, `sslmode=require`)

## Setup

1. **Initialize the database schema** once by pasting [internal/db/schema.sql](internal/db/schema.sql) into the Supabase **SQL Editor** and running it.
2. **Create your local `.env` file** from the template:
   ```bash
   cp .env.example .env
   ```
3. **Configure required variables in `.env`**:
   - `DATABASE_URL`: Your Supabase Session Pooler PostgreSQL URL.
   - `PULSE_ADMIN_KEY`: An administrator key (at least 32 characters, required by the `api` service), generated locally with:
     ```bash
     openssl rand -hex 32
     ```
4. **Start both services** with Docker Compose:
   ```bash
   docker compose up --build -d
   ```

## Service Lifecycle & Scaling

Both `api` and `worker` are built from the same [Dockerfile](Dockerfile) image and managed independently in [docker-compose.yml](docker-compose.yml):

- **Start both services**:
  ```bash
  docker compose up -d
  ```
- **Start or stop only the API** (background monitoring by running workers continues uninterrupted):
  ```bash
  docker compose up -d api
  docker compose stop api
  ```
- **Start or stop only the worker** (stops background monitoring; the API remains fully operational):
  ```bash
  docker compose up -d worker
  docker compose stop worker
  ```
- **Scale worker replicas independently** (workers coordinate via PostgreSQL `FOR UPDATE SKIP LOCKED`):
  ```bash
  docker compose up -d --scale worker=3
  ```
  Ensure total database connections across all running API and worker containers remain below your PostgreSQL/pooler connection limit (`total_instances * DB_MAX_CONNS`).

## Basic Usage

Verify process liveness and database readiness:

```bash
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
```

Create a client using your `PULSE_ADMIN_KEY` (save the returned `api_key.key` immediately—it is displayed only once):

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/admin/clients \
  -H "Authorization: Bearer <your-pulse-admin-key>" \
  -H "Content-Type: application/json" \
  -d '{"name":"Client A"}'
```

Create a monitor using the client's API key:

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/monitors \
  -H "Authorization: Bearer <client-api-key>" \
  -H "Content-Type: application/json" \
  -d '{"name":"Example API","url":"https://example.com","interval_seconds":60,"timeout_seconds":5}'
```

## API Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/healthz` | Public | Process liveness probe |
| `GET` | `/readyz` | Public | Database connectivity readiness probe |
| `POST` | `/api/v1/admin/clients` | Admin Key | Create a client and issue its initial API key |
| `POST` | `/api/v1/admin/clients/{client_id}/api-keys` | Admin Key | Issue an additional API key for a client |
| `DELETE` | `/api/v1/admin/api-keys/{key_id}` | Admin Key | Revoke an API key |
| `POST` | `/api/v1/monitors` | Client Key | Create a monitor for the authenticated client |
| `GET` | `/api/v1/monitors` | Client Key | List monitors for the authenticated client |
| `GET` | `/api/v1/monitors/{id}` | Client Key | Get monitor details by ID (tenant-scoped) |
| `DELETE` | `/api/v1/monitors/{id}` | Client Key | Delete a monitor and cascade its check history |
| `GET` | `/api/v1/monitors/{id}/checks` | Client Key | List recent check results for a monitor |
| `GET` | `/api/v1/monitors/{id}/stats` | Client Key | Get uptime and latency stats for a monitor |

See [docs/API.md](docs/API.md) for complete request/response schemas and validation rules.

## Limitations

- **Local demo-grade project**: Intended for local demonstration; independent service processes and PostgreSQL coordination support independent scaling, but no production deployment, dynamic autoscaling, or load testing has been performed.
- **Non-durable in-memory queue**: Queued check tasks in a worker instance's work channel do not survive process restarts, and missed intervals during worker downtime are not replayed.
- **At-least-once checks**: Claim-token fencing prevents stale DB overwrites, but an outbound HTTP check can repeat if a worker process crashes after the HTTP request and before the DB commit.
- **Basic SSRF protections**: Dial-path IP and DNS validation are basic application-level safeguards, not a production-grade network egress firewall.
