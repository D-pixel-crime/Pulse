# Pulse

Pulse is a lightweight, demo-grade API uptime monitor written in Go and backed by hosted PostgreSQL (Supabase).

Pulse runs locally via Docker Compose (or directly on the host) and connects to Supabase using the IPv4-compatible shared Session Pooler on port 5432 with SSL required. Pulse is **designed to support horizontal scaling through multiple instances sharing PostgreSQL**: PostgreSQL coordinates monitor claims across independent instances using row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`), expiring leases, and claim-token fencing.

Each instance maintains its own bounded worker pool and in-memory work channel (sized to `WORKER_COUNT`). It periodically executes outbound HTTP/HTTPS health checks against registered endpoints across all clients, tracks monitor health state transitions, stores check history in PostgreSQL, and exposes a REST API with administrator key provisioning and per-client API-key authentication with tenant-level monitor isolation.

> **Architecture & Scope**:
> - `/healthz` and `/readyz` remain public.
> - `/api/v1/admin/*` routes require `Authorization: Bearer <PULSE_ADMIN_KEY>` (minimum 32 characters) for provisioning clients and issuing or revoking client API keys.
> - All other `/api/v1/*` routes require a per-client Bearer API key (`pulse_<key-uuid>_<secret>`), restricting monitor CRUD, check history, and statistics to the authenticated client.
> - This is API-key-based client authentication (no public self-registration, user logins, passwords, sessions, or OAuth).
> - Cloud deployment (AWS, ECS, EC2, autoscaling) is explicitly out of scope. While the PostgreSQL-backed claim and lease architecture is designed to support multiple instances sharing a database, outbound HTTP check execution is at-least-once rather than exactly-once, and horizontal autoscaling has not been deployed or load-tested.

---

## Architecture

```mermaid
flowchart TD
    subgraph Instance1["Pulse Instance 1"]
        API1["REST API Server (APP_ADDR)"]
        Scheduler1["In-Process Scheduler (1s ticker)"]
        InFlight1["In-Flight Set (local dedup)"]
        Queue1["Bounded Work Channel (cap = WORKER_COUNT)"]
        Workers1["Worker Pool (5 workers default)"]
        Checker1["Safe HTTP Checker (Basic SSRF Protection)"]
    end

    subgraph Instance2["Pulse Instance 2 (Optional Replica)"]
        API2["REST API Server (APP_ADDR)"]
        Scheduler2["In-Process Scheduler (1s ticker)"]
        InFlight2["In-Flight Set (local dedup)"]
        Queue2["Bounded Work Channel (cap = WORKER_COUNT)"]
        Workers2["Worker Pool (5 workers default)"]
        Checker2["Safe HTTP Checker (Basic SSRF Protection)"]
    end

    DB[("Supabase PostgreSQL\n(clients, api_keys, monitors, check_results)")]
    Targets["Target HTTP/HTTPS Endpoints"]

    API1 -->|"Auth, Admin, Tenant-Scoped CRUD/Stats, /readyz"| DB
    API2 -->|"Auth, Admin, Tenant-Scoped CRUD/Stats, /readyz"| DB

    Scheduler1 -->|"Global Claim Due Monitors\n(FOR UPDATE SKIP LOCKED)"| DB
    Scheduler2 -->|"Global Claim Due Monitors\n(FOR UPDATE SKIP LOCKED)"| DB

    Scheduler1 -->|"Deduplicate"| InFlight1
    Scheduler1 -->|"Non-blocking send"| Queue1
    Queue1 -->|"Dequeue"| Workers1
    Workers1 -->|"HTTP GET"| Checker1
    Checker1 -->|"Outbound request"| Targets
    Workers1 -->|"Tx: insert check_results + fenced update"| DB
    Workers1 -->|"Release marker"| InFlight1

    Scheduler2 -->|"Deduplicate"| InFlight2
    Scheduler2 -->|"Non-blocking send"| Queue2
    Queue2 -->|"Dequeue"| Workers2
    Workers2 -->|"HTTP GET"| Checker2
    Checker2 -->|"Outbound request"| Targets
    Workers2 -->|"Tx: insert check_results + fenced update"| DB
    Workers2 -->|"Release marker"| InFlight2
```

### Architectural Principles

1. **PostgreSQL as Source of Truth & Coordination Tier**:
   - PostgreSQL stores all durable state in four relational tables: `clients`, `api_keys`, `monitors`, and `check_results`. There is no persistent jobs table or external message broker.
   - Multi-instance coordination is handled natively in PostgreSQL via `ClaimDueMonitors` using `SELECT ... FOR UPDATE OF m SKIP LOCKED`. Claimed monitors receive a fresh UUID `claim_token` and an expiring lease (`claim_expires_at = db_clock.current_time + timeout_seconds + 30s`) without advancing `next_check_at`.
   - **Global Scheduling & Retention**: The scheduler, worker pool, and 90-day check retention loop operate globally across all clients' monitors.
   - **Claim-Token Fencing**: Workers perform outbound HTTP requests outside database transactions, then commit results within a transaction that verifies `m.claim_token = $6 AND m.claim_expires_at > db_clock.current_time`. Stale workers whose leases expired cannot overwrite newer claims.

2. **In-Process Queue vs. Durable Storage**:
   - **PostgreSQL**: Stores clients, SHA-256 key hashes, monitor configuration, current health status, and check history.
   - **PostgreSQL Claims**: Coordinate work safely between independent application instances.
   - **In-Memory Channel**: Temporarily holds claimed work items dispatched to local worker goroutines within that process. The channel is bounded (capacity equals `WORKER_COUNT`), is not durable, and does not survive process restarts. If the channel is full, the claim is released immediately in PostgreSQL so it remains due on the next tick.

3. **Administrator Provisioning & Per-Client API-Key Authentication**:
   - **Administrator Credential (`PULSE_ADMIN_KEY`)**: Minimum 32 characters, validated via SHA-256 + `crypto/subtle.ConstantTimeCompare`, protecting `/api/v1/admin/*` endpoints. It cannot be used to access client monitor endpoints.
   - **Per-Client API Keys**: Created exclusively by the administrator (`pulse_<key-uuid>_<secret>`, using 32 random bytes from `crypto/rand` encoded as hex). The full API key is displayed **only once** when issued; PostgreSQL stores only the SHA-256 hash (`BYTEA`).
   - **Key Revocation**: `DELETE /api/v1/admin/api-keys/{key_id}` sets `revoked_at` without deleting the record. Revoked keys fail authentication (`401 Unauthorized`) immediately on subsequent requests.
   - **Tenant Isolation**: After authenticating a client's API key, its `client_id` is attached to the request context and enforced in every SQL query for monitors, check history, and statistics. Accessing another client's monitor returns `404 Not Found`.

---

## Prerequisites

- **Go**: Version 1.27+ matching `go.mod` (for direct host runs and verification).
- **Docker**: Docker Desktop with WSL integration, or Docker Engine inside WSL.
- **Supabase Project**: A Supabase PostgreSQL database reachable via the IPv4-compatible shared Session Pooler on port 5432 with SSL required.

---

## Database Setup

Pulse does not use database migration frameworks (e.g., Goose, Flyway, Migrate) or automatic schema execution on application startup. The complete, idempotent schema is defined in a single file:

[`internal/db/schema.sql`](internal/db/schema.sql)

To initialize a Supabase database:

1. Open the **Supabase Dashboard** and navigate to the **SQL Editor**.
2. Open [`internal/db/schema.sql`](internal/db/schema.sql) in this repository.
3. Copy the entire SQL content into a new query window in Supabase and execute it once.
4. Verify in the **Table Editor** that `clients`, `api_keys`, `monitors`, and `check_results` and their associated indexes exist.

---

## Environment Setup

Pulse reads configuration from environment variables defined in [`internal/config/config.go`](internal/config/config.go). A template is available in [`.env.example`](.env.example).

Generate a random 32+ character `PULSE_ADMIN_KEY` (for example, `openssl rand -hex 32`) and configure it alongside `DATABASE_URL` in your local `.env` file before starting Pulse.

| Variable | Description |
|---|---|
| `DATABASE_URL` | Supabase IPv4 shared Session Pooler connection string (port 5432, `sslmode=require`) |
| `PULSE_ADMIN_KEY` | Administrator Bearer secret for `/api/v1/admin/*` routes (minimum 32 characters) |
| `APP_ADDR` | Listen address (`0.0.0.0:8080` in container; defaults to `127.0.0.1:8080` on host) |
| `DB_MAX_CONNS` | Maximum database connections per instance (default `5`, range `1`–`20`) |
| `WORKER_COUNT` | Fixed worker pool size and work queue channel capacity (default `5`, range `1`–`64`) |
| `SCHEDULER_POLL_INTERVAL` | Poller tick duration for claiming due monitors (default `1s`) |

> [!NOTE]
> Go does not automatically load `.env` files when executed directly on the host. Docker Compose automatically handles `.env` variable interpolation for the container. Never commit `.env` or secret values to Git.

---

## Running with Docker Compose

Start the Pulse application container:

```bash
docker compose up --build -d
```

Check process logs:

```bash
docker compose logs -f app
```

Shut down the application:

```bash
docker compose down
```

> [!NOTE]
> Do not use `docker compose down -v` as routine shutdown. Pulse connects to hosted Supabase PostgreSQL; there is no local database volume to purge.

---

## Health Verification

Verify application liveness and Supabase database readiness using `curl`:

```bash
# Check process liveness
curl http://127.0.0.1:8080/healthz

# Check database readiness (verifies active connectivity to Supabase)
curl http://127.0.0.1:8080/readyz
```

Expected outputs:
- `/healthz`: `{"status":"ok"}`
- `/readyz`: `{"status":"ready"}` (returns HTTP 503 `{"status":"unavailable","error":"database unavailable"}` if Supabase is unreachable or uninitialized).

---

## Demonstration Walkthrough

The walkthrough below uses `jq` so that returned client IDs and one-time API keys are captured directly into shell variables without printing secrets to terminal logs or recording literal keys in shell history.

### 1. Provision Clients as Administrator

Prompt for your administrator key without echoing it or recording it in shell history (never use `PULSE_ADMIN_KEY` for `/api/v1/monitors`):

```bash
read -r -s -p "PULSE_ADMIN_KEY: " PULSE_ADMIN_KEY && printf '\n' && export PULSE_ADMIN_KEY
```

Create **Client A** and capture `CLIENT_A_ID`, `KEY_A_ID`, and its one-time key `CLIENT_A_KEY` without printing the secret:

```bash
CLIENT_A_RESP=$(curl -s -X POST http://127.0.0.1:8080/api/v1/admin/clients \
  -H "Authorization: Bearer ${PULSE_ADMIN_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"name":"Client A"}')
export CLIENT_A_ID=$(printf '%s' "${CLIENT_A_RESP}" | jq -r '.client.id')
export KEY_A_ID=$(printf '%s' "${CLIENT_A_RESP}" | jq -r '.api_key.id')
export CLIENT_A_KEY=$(printf '%s' "${CLIENT_A_RESP}" | jq -r '.api_key.key')
unset CLIENT_A_RESP
printf 'CLIENT_A_ID=%s\nKEY_A_ID=%s\n' "${CLIENT_A_ID}" "${KEY_A_ID}"
```

Create **Client B** and capture `CLIENT_B_ID` and its one-time key `CLIENT_B_KEY` without printing the secret:

```bash
CLIENT_B_RESP=$(curl -s -X POST http://127.0.0.1:8080/api/v1/admin/clients \
  -H "Authorization: Bearer ${PULSE_ADMIN_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"name":"Client B"}')
export CLIENT_B_ID=$(printf '%s' "${CLIENT_B_RESP}" | jq -r '.client.id')
export CLIENT_B_KEY=$(printf '%s' "${CLIENT_B_RESP}" | jq -r '.api_key.key')
unset CLIENT_B_RESP
printf 'CLIENT_B_ID=%s\n' "${CLIENT_B_ID}"
```

### 2. Verify Authentication Boundaries

Unauthenticated requests, malformed keys, or using `PULSE_ADMIN_KEY` on client routes return `401 Unauthorized`:

```bash
curl -i http://127.0.0.1:8080/api/v1/monitors
curl -i http://127.0.0.1:8080/api/v1/monitors -H "Authorization: Bearer ${PULSE_ADMIN_KEY}"
```

Using a client key on an admin endpoint also returns `401 Unauthorized`:

```bash
curl -i -X POST http://127.0.0.1:8080/api/v1/admin/clients \
  -H "Authorization: Bearer ${CLIENT_A_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"name":"Unauthorized"}'
```

### 3. Create & Manage Monitors (Tenant-Scoped)

Create a monitor as Client A and capture its monitor ID:

```bash
MONITOR_A_ID=$(curl -s -X POST http://127.0.0.1:8080/api/v1/monitors \
  -H "Authorization: Bearer ${CLIENT_A_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Example Public API",
    "url": "https://example.com",
    "interval_seconds": 30,
    "timeout_seconds": 5
  }' | jq -r '.id')
printf 'MONITOR_A_ID=%s\n' "${MONITOR_A_ID}"
```

List monitors, retrieve check history, and inspect sliding-window statistics as Client A:

```bash
curl -s "http://127.0.0.1:8080/api/v1/monitors" \
  -H "Authorization: Bearer ${CLIENT_A_KEY}"

curl -s "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}" \
  -H "Authorization: Bearer ${CLIENT_A_KEY}"

curl -s "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}/checks?limit=10" \
  -H "Authorization: Bearer ${CLIENT_A_KEY}"

curl -s "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}/stats?hours=24" \
  -H "Authorization: Bearer ${CLIENT_A_KEY}"
```

Client B cannot list, view, inspect history/stats for, or delete Client A's monitor (`404 Not Found` for single-resource operations, empty list for `GET /api/v1/monitors`):

```bash
curl -s "http://127.0.0.1:8080/api/v1/monitors" \
  -H "Authorization: Bearer ${CLIENT_B_KEY}"

curl -i "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}" \
  -H "Authorization: Bearer ${CLIENT_B_KEY}"

curl -i "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}/checks" \
  -H "Authorization: Bearer ${CLIENT_B_KEY}"

curl -i -X DELETE "http://127.0.0.1:8080/api/v1/monitors/${MONITOR_A_ID}" \
  -H "Authorization: Bearer ${CLIENT_B_KEY}"
```

### 4. Revoke an API Key and Issue a Replacement Key

Revoke Client A's key using the captured `KEY_A_ID`:

```bash
curl -i -X DELETE "http://127.0.0.1:8080/api/v1/admin/api-keys/${KEY_A_ID}" \
  -H "Authorization: Bearer ${PULSE_ADMIN_KEY}"
```

Returns `204 No Content`. Subsequent requests using `CLIENT_A_KEY` immediately fail with `401 Unauthorized`, while `CLIENT_B_KEY` continues to work:

```bash
curl -i "http://127.0.0.1:8080/api/v1/monitors" \
  -H "Authorization: Bearer ${CLIENT_A_KEY}"

curl -i "http://127.0.0.1:8080/api/v1/monitors" \
  -H "Authorization: Bearer ${CLIENT_B_KEY}"
```

Issue a replacement key for Client A using the previously captured `CLIENT_A_ID` (without printing the secret):

```bash
CLIENT_A_REPLACEMENT_RESP=$(curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/clients/${CLIENT_A_ID}/api-keys" \
  -H "Authorization: Bearer ${PULSE_ADMIN_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"name":"Replacement key"}')
export CLIENT_A_KEY=$(printf '%s' "${CLIENT_A_REPLACEMENT_RESP}" | jq -r '.key')
export KEY_A_ID=$(printf '%s' "${CLIENT_A_REPLACEMENT_RESP}" | jq -r '.id')
unset CLIENT_A_REPLACEMENT_RESP
printf 'NEW_KEY_A_ID=%s\n' "${KEY_A_ID}"
```

---

## Optional Multi-Instance Demonstration

To demonstrate multi-instance coordination, you can run two local Pulse processes simultaneously against the same Supabase database:
- Both instances connect to the same Supabase database with the same `DATABASE_URL` and `PULSE_ADMIN_KEY`.
- Both schedulers tick every 1 second and run `ClaimDueMonitors` globally across all clients.
- PostgreSQL executes `SELECT ... FOR UPDATE SKIP LOCKED` so each due monitor is claimed by exactly one instance.

> [!NOTE]
> Keep `DB_MAX_CONNS` conservative (e.g. 3–5 per instance) so total application connections (`instance_count × DB_MAX_CONNS`) remain well within your Supabase pooler limit.

---

## Limitations

- **At-least-once HTTP Execution**: Network requests are at-least-once. If a crash occurs after HTTP execution but before transaction commit, another instance will retry the check after lease expiration.
- **In-Memory Channel**: The work queue lives in memory; tasks in the channel do not survive process restarts.
- **Paused Checks**: Checks pause while application instances are stopped; missed intervals are never replayed upon restart.
- **API-Key Client Authentication Only**: Authentication uses administrator-provisioned per-client API keys. There is no public self-registration, user login, password auth, or OAuth.
- **Basic SSRF Protections**: Custom dial-path IP validation and DNS checking are basic safeguards for demo purposes and do not replace production network egress firewalls.

---

## Verification Commands

Validate the codebase formatting, compilation, static analysis, and Docker Compose configuration:

```bash
# Verify formatting (expects clean/empty output)
gofmt -l .

# Build all packages
go build ./...

# Static analysis
go vet ./...

# Validate Docker Compose configuration
docker compose config --quiet
```
