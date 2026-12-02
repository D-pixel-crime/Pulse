# Pulse

Pulse is a lightweight, demo-grade API uptime monitor written in Go and backed by PostgreSQL (Supabase). It periodically checks HTTP/HTTPS endpoints, records response status and latency, evaluates health state transitions, and exposes a REST API for tenant-scoped monitor management and uptime statistics.

## Features

- **API Uptime Monitoring**: Periodic HTTP/HTTPS checks with status transitions (`UNKNOWN`, `UP`, and `DOWN` after 3 consecutive failures).
- **Per-Client API-Key Authentication**: Administrator-provisioned client API keys (`pulse_<key-uuid>_<secret>`, stored as SHA-256 hashes) with tenant-isolated monitor CRUD, history, and stats, plus key revocation.
- **Monitor History & Statistics**: Recent check history and sliding-window availability and average latency metrics (with 90-day background check retention).
- **PostgreSQL-Backed Scheduling & Coordination**: Multi-instance due-monitor claiming via `SELECT ... FOR UPDATE SKIP LOCKED`, expiring leases, and claim-token fencing.
- **Bounded Worker Pool**: Fixed-size goroutine pool and bounded in-memory work channel sized to `WORKER_COUNT`, with in-flight deduplication.
- **Basic SSRF Protections**: Scheme validation, credential rejection, proxy/redirect disabling, and dial-path DNS/IP filtering against loopback, private, link-local, multicast, and reserved ranges.

## Tech Stack

- **Go** (standard library `net/http`, `log/slog`, `crypto/rand`, `crypto/sha256`)
- **PostgreSQL / Supabase**
- **pgx/v5** (`pgxpool`)
- **Docker / Docker Compose**

## Architecture

Each Pulse instance runs as a single Go process containing the REST API server, a 1-second background scheduler, a bounded in-memory work channel, a fixed worker pool, an HTTP checker, and a daily retention loop.

PostgreSQL is the single source of truth and coordinates work across independent Pulse instances using row-level claims (`SELECT ... FOR UPDATE SKIP LOCKED`), expiring leases, and claim-token fencing. Outbound HTTP checks execute outside database transactions, and results commit atomically with schedule updates.

Each instance maintains its own bounded in-memory work channel and worker pool (`WORKER_COUNT`). The in-memory queue is **not durable** and does not survive process restarts; if an instance stops or the queue is full, claims are released or expire so monitors remain eligible for future checks. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for full details.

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
   - `PULSE_ADMIN_KEY`: An administrator key (at least 32 characters), generated locally with:
     ```bash
     openssl rand -hex 32
     ```
4. **Start Pulse** with Docker Compose:
   ```bash
   docker compose up --build -d
   ```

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

- **Local demo-grade project**: Intended for local demonstration; no cloud deployment, autoscaling, or load testing has been performed.
- **Non-durable in-memory queue**: Queued check tasks in an instance's work channel do not survive process restarts, and missed intervals during downtime are not replayed.
- **At-least-once checks**: Claim-token fencing prevents stale DB overwrites, but an outbound HTTP check can repeat if a process crashes after the HTTP request and before the DB commit.
- **Basic SSRF protections**: Dial-path IP and DNS validation are basic application-level safeguards, not a production-grade network egress firewall.
