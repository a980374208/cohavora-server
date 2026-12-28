# Cohavora Server

**English** · [简体中文](README.zh-CN.md)

Cohavora Server is a clean-room [Go](go.mod) backend for the Cohavora Windows, Linux, Android and HarmonyOS clients, independently implemented with reference to OpenMeeting's business logic. One binary handles sign-in, contacts, calls, meeting controls, real-time events and the admin console. LiveKit carries the audio and video.

[Quick start](#quick-start) · [Run from source](#run-from-source) · [Configuration](#configuration) · [API](#api) · [Operations](#operations) · [Development](#development)

## Quick start

Use the [Docker Compose stack](deployments/docker-compose.yml) for a complete local environment. Run the commands from the repository root with Docker and the Compose plugin installed.

> [!WARNING]
> Use an isolated development machine. The example publishes database, admin and metrics ports on host interfaces, uses shared development credentials and enables public registration. Restrict access before starting the stack on a shared network.

```bash
docker compose -f deployments/docker-compose.yml up -d --build
docker compose -f deployments/docker-compose.yml ps
```

Compose starts MongoDB 6.0.2, Redis 7.0.0, LiveKit (pinned to `v1.14.1` by digest by default; override via `COHAVORA_LIVEKIT_IMAGE`, e.g. `livekit/livekit-server:latest` or a specific tag) and Cohavora Server. Once the server is healthy, check the public API.

```bash
curl -fsS http://127.0.0.1:11102/healthz
curl -fsS http://127.0.0.1:11102/readyz
```

Both endpoints should return HTTP 200 with `{"status":"ok"}`. Readiness checks MongoDB, Redis and the configured application handlers. Verify media separately by joining a meeting from two clients.

### First admin sign-in

Open the [admin console](http://127.0.0.1:11022/admin/ui). The default founder list is empty. Adding a founder grants access to an existing account.

1. On a fresh, isolated stack, create a user with `POST /admin/user/register` on port `11022`. Send a JSON object with `account`, `nickname` and `password`. Skip this step if the account already exists.

   ```bash
   curl -fsS http://127.0.0.1:11022/admin/user/register \
     -H 'Content-Type: application/json' \
     -d '{"account":"your-account","nickname":"Admin","password":"<your-strong-password>"}'
   ```
2. Add the account or user ID to `OPENMEETING_ORG_FOUNDERS`. Disable public registration once provisioning is complete.
3. Recreate the server container, then sign in with that account. In Bash, replace `your-account` with the account you created.

```bash
export OPENMEETING_ORG_FOUNDERS='your-account'
export COHAVORA_ALLOW_PUBLIC_REGISTER=false
docker compose -f deployments/docker-compose.yml up -d cohavora-server
```

Keep these settings in the environment used for future Compose runs. To stop the stack and keep its named data volumes, run `docker compose -f deployments/docker-compose.yml down`.

### Production deployment

For staging or production environments, use the split production stack [docker-compose.prod.yml](deployments/docker-compose.prod.yml) together with [server.prod.example.yml](config/server.prod.example.yml) and [.env.prod.example](deployments/.env.prod.example):

- Sets `COHAVORA_ENV=production` (`server.environment: "production"`), which enforces distinct public/admin JWT secrets, rejects known development placeholder secrets, requires a `>= 32`-byte LiveKit API secret, and requires MongoDB and Redis authentication at startup.
- Runs MongoDB as an authenticated single-node replica set (`--auth --replSet rs0 --keyFile`, auto-initialized on first boot for multi-document organization transactions; include `replicaSet=rs0` in `COHAVORA_MONGO_URI`) and Redis (`--requirepass`) on an internal-only Docker network with **no host ports published**.
- Keeps container internal listeners on `0.0.0.0` for container-to-container bridge networking while binding Admin (`11022`) and Prometheus metrics (`21100`) strictly to host `127.0.0.1` and disabling public self-registration (`COHAVORA_ALLOW_PUBLIC_REGISTER=false`).
- Keeps LiveKit raw port `7880` internal so clients connect exclusively through the protected signaling proxy (`17880`), and uses single-port UDP Mux (`COHAVORA_LIVEKIT_UDP_PORT`, default `7882/udp`) plus TCP ICE fallback (`COHAVORA_LIVEKIT_TCP_PORT`, default `7881/tcp`) mapped 1:1 between host and container.

```bash
cp deployments/.env.prod.example deployments/.env.prod
# Fill all mandatory secrets in deployments/.env.prod
docker compose --env-file deployments/.env.prod -f deployments/docker-compose.prod.yml up -d --build
```

## Run from source

Choose this path when you already have MongoDB, Redis and LiveKit. Organization multi-document transactions require a MongoDB replica set—for a local single-node `mongod`, start it with `--replSet rs0`, initialize it once via `mongosh --eval 'rs.initiate()'`, and include `replicaSet=rs0` in `mongo.uri`. You need [Go 1.22.7 or later](go.mod). The commands below use Bash. If you ran the full Compose stack, stop it first or assign separate ports to the local process.

1. Copy [the configuration template](config/server.example.yml) to `config/server.yml` if you do not already have a local file. Git ignores this path.

   ```bash
   cp -n config/server.example.yml config/server.yml
   ```

2. Set separate public and admin signing secrets, each at least 32 bytes. Supply the LiveKit API key and secret from your LiveKit deployment. Check the database addresses and credentials in [Configuration](#configuration).
3. Configure LiveKit to send signed webhooks to `POST /webhook/livekit` on the public listener. Use a URL reachable **from LiveKit**. For example, two processes on the same host can use `http://127.0.0.1:11102/webhook/livekit`.
4. Build and start the server, then run the [health checks](#quick-start) in another terminal.

   ```bash
   go build -trimpath -o out/cohavora-server ./cmd/cohavora-server
   ./out/cohavora-server -version
   ./out/cohavora-server -config config/server.yml -mode all
   ```

`make build` produces the same binary. For a versioned build, pass `-ldflags "-s -w -X main.Version=0.1.0"` to `go build` before the package path. Send `SIGINT` or `SIGTERM` for a graceful shutdown.

## Architecture

The server is a modular monolith. MongoDB stores user, organization and meeting records. Redis backs sessions, presence, event delivery, rate limits and distributed locks. The signaling proxy checks admission and revocation before forwarding connections to LiveKit.

| Listener | Default port | Active modes | Entry points |
| --- | --- | --- | --- |
| Public HTTP and WebSocket | `11102` | `all`, `public` | `/user/*`, `/directory/*`, `/contact/*`, `/call/*`, `/meeting/*`, `/ws/events`, `/webhook/livekit`, `/healthz`, `/readyz` |
| Admin HTTP | `11022` | `all`, `admin` | `/`, `/admin/ui`, `/admin/*` |
| LiveKit signaling | `17880` | `all`, `public` | `/rtc`, `/rtc/v1` and their `/validate` paths |
| Prometheus | `21100` | All modes when enabled | `/metrics` |

The default mode is `all`. When running `public` and `admin` as separate processes on the same host, give them different metrics ports or disable metrics on one of them. When running the container image in `admin` mode, override its default health check to probe `http://127.0.0.1:11022/healthz` instead of port `11102`.

```mermaid
flowchart LR
    C["Cohavora"] -->|"HTTP / WS · 11102"| S["Cohavora Server"]
    C -->|"RTC signaling · 17880"| S
    A["Admin UI"] -->|"HTTP · 11022"| S
    S -->|"API / signaling"| L["LiveKit"]
    L -->|"Webhooks"| S
    C <-->|"Audio / video"| L
    S --> M[("MongoDB")]
    S --> R[("Redis")]
```

## Configuration

The [loader](internal/config/config.go) reads YAML, applies non-empty environment variables and normalizes defaults. The [example YAML](config/server.example.yml) leaves credentials blank. The [container image](deployments/Dockerfile) uses it as `/app/config/server.yml`. Compose supplies environment values even when you mount your own YAML.

| Environment variable | YAML field | Purpose |
| --- | --- | --- |
| `COHAVORA_ENV` | `server.environment` | Set to `production` to enforce strict secret/database startup guardrails |
| `COHAVORA_PUBLIC_TOKEN_SECRET` | `auth.publicToken.secret` | Public JWT signing key |
| `COHAVORA_ADMIN_TOKEN_SECRET` | `auth.adminToken.secret` | Admin JWT signing key |
| `COHAVORA_MONGO_URI` | `mongo.uri` | MongoDB connection URI. The template sets `mongo.database` to `openmeeting_v1` |
| `COHAVORA_MONGO_USERNAME` | `mongo.username` | Optional MongoDB username override |
| `COHAVORA_MONGO_PASSWORD` | `mongo.password` | Optional MongoDB password override |
| `COHAVORA_REDIS_ADDR` | `redis.address` | Comma-separated `host:port` entries |
| `COHAVORA_REDIS_PASSWORD` | `redis.password` | Redis password |
| `COHAVORA_LIVEKIT_URL` | `livekit.url` | Comma-separated signaling URLs returned to clients |
| `COHAVORA_LIVEKIT_INNER_URL` | `livekit.innerURL` | Internal LiveKit HTTP endpoint used by the server |
| `COHAVORA_LIVEKIT_API_KEY` | `livekit.apiKey` | LiveKit API and webhook key |
| `COHAVORA_LIVEKIT_API_SECRET` | `livekit.apiSecret` | Corresponding LiveKit secret |
| `COHAVORA_ALLOW_PUBLIC_REGISTER` | `server.admin.allowPublicRegister` | Allow unauthenticated registration (default `true`) |
| `OPENMEETING_ORG_FOUNDERS` | `server.admin.orgFounders` | Adds comma-separated accounts or user IDs to the YAML list |
| `COHAVORA_LIVEKIT_IMAGE` | *Compose only* | LiveKit container image in [Compose](deployments/docker-compose.yml) (defaults to digest-pinned `v1.14.1`; set `livekit/livekit-server:latest` or a specific tag to override) |

### Network addresses

| Destination | From the host | From the server container |
| --- | --- | --- |
| MongoDB | `localhost:37017` | `mongo:27017` |
| Redis | `localhost:16379` | `redis:6379` |
| LiveKit control API | `http://127.0.0.1:17883` | `http://livekit:7880` |

For phones and other remote clients, replace the default `ws://127.0.0.1:17880` with a signaling URL they can reach. Keep the internal LiveKit HTTP port private. Compose maps LiveKit media separately on `17881/tcp` and `17882/udp`.

The server listens over plain HTTP and WebSocket; terminate TLS (`https://` and `wss://`) at a reverse proxy for production clients and configure `server.public.trustedProxies` and `server.admin.trustedProxies` in YAML so IP rate limits see real client addresses instead of the proxy IP. Optional mobile call-wakeup push channels (`push.fcm`, `push.mipush` and `push.webhook`) are also configured in [YAML](config/server.example.yml) rather than environment variables.

## API

Public JSON requests use `POST` and require a non-empty `operationID` header. Include the access token in the `token` header for protected routes. Check the application field `errCode` even when HTTP returns 200. A successful business response has `errCode: 0`.

To check the authentication boundary without an account, send a request without a token.

```bash
curl -sS http://127.0.0.1:11102/meeting/get_meetings \
  -H 'Content-Type: application/json' \
  -H 'operationID: readme-auth-check' \
  -d '{}'
```

Expect `errCode: 1502` for the missing token. For real requests, use a distinct operation ID for each operation. Clients receive events through the authenticated `GET /ws/events` WebSocket. LiveKit sends signed events to `POST /webhook/livekit`.

<details>
<summary>Public API routes by prefix</summary>

Combine the prefix and action with a slash, for example `POST /meeting/join_meeting`. The [public router](internal/transport/publichttp/router.go) defines authentication and rate limits.

| Prefix | POST actions |
| --- | --- |
| `/user` | `login`, `refresh_token`, `sessions`, `revoke_session`, `get_users_info`, `update_user_password`, `logout`, `get_profile`, `update_profile`, `register_push_token`, `unregister_push_token` |
| `/directory` | `search`, `get_org_tree`, `get_dept_members` |
| `/contact` | `sync_snapshot`, `upsert_relation`, `remove_relation`, `manage_group`, `send_request`, `handle_request`, `list_requests` |
| `/call` | `start`, `accept`, `reject`, `cancel`, `active` |
| `/meeting` | `book_meeting`, `create_immediate_meeting`, `join_meeting`, `get_meeting_token`, `request_agent_token`, `get_agent_status`, `update_meeting`, `get_meeting`, `get_meetings`, `leave_meeting`, `end_meeting`, `set_personal_setting`, `get_personal_setting`, `operate_meeting_all_stream`, `modify_meeting_participant_name`, `remove_participants`, `set_meeting_host_info` |

</details>

<details>
<summary>Admin API routes and access</summary>

The [admin router](internal/transport/adminhttp/router.go) serves the console at `/` and `/admin/ui`. It rate-limits `POST /admin/login` and `POST /admin/user/register`. The routes below require a founder session. Send the `adminToken` returned by login via `Authorization: Bearer <adminToken>` or `token`.

| Method | Founder routes |
| --- | --- |
| `GET` | `/admin/me`, `/admin/org/snapshot`, `/admin/org/overview`, `/admin/org/memberships`, `/admin/org/employee_records` |
| `POST` | `/admin/logout`, `/admin/org/apply`, `/admin/org/users/query`, `/admin/org/commit`, `/admin/org/upsert_department`, `/admin/user/import/json`, `/admin/user/import/xlsx`, `/admin/user/set_status`, `/admin/user/force_logout` |

</details>

### Contracts

- [HTTP & WebSocket Contract](docs/specs/http_ws_contract.md)
- [Wire & Configuration Contract](docs/specs/wire_and_config_contract.md)
- [Storage Contract](docs/specs/storage_contract.md)

## Operations

| Symptom | What to check |
| --- | --- |
| The server exits at startup | Check the YAML path, required signing secrets and port conflicts. Run `docker compose -f deployments/docker-compose.yml logs --tail=100 cohavora-server` for container logs. |
| `/healthz` succeeds but `/readyz` returns 503 | Check MongoDB and Redis connectivity, credentials and dependency logs. The admin listener exposes only `/healthz` for probes. |
| Admin sign-in fails | Confirm that the account exists, is enabled and appears in the founder list by account or user ID. |
| Sign-in works but joining a meeting fails | Check the client-facing signaling URL, proxy reachability, LiveKit credentials and webhook destination. If connected without media, check the RTC ports. |

Prometheus scrapes `http://127.0.0.1:21100/metrics` in the default setup. Configure log format, output and rotation under `log`. Compose persists server logs in the volume mounted at `/app/logs`.

### Sessions and meeting state

- Use `previousSecrets` during signing key rotation. Each current and previous key must be at least 32 bytes after trimming. Public sessions support refresh rotation, grace periods and per-platform limits.
- Redis locks serialize organization writes and room metadata updates. The meeting service checks room state before closing a room and reads back LiveKit metadata after a failed update. Investigate `sync_uncertain` log entries by comparing the stored meeting with the live room.
- Meeting presence uses a tri-state Redis cache: active room keys, short-lived confirmed-idle markers (5-minute TTL) that permit the fast path without querying LiveKit, and unknown/missing entries. When keys are missing or lost, call and presence checks query LiveKit rooms directly and backfill Redis.

### Maintenance tools

[Configuration migration](scripts/migrate_legacy_config.py) requires Python 3 and PyYAML. Use a fresh output path because the script overwrites the destination. Omit `--env-file` if you have no legacy environment file. Protect the generated file as it may contain credentials.

```bash
python scripts/migrate_legacy_config.py \
  --input /path/to/legacy/config \
  --output /path/to/private/server.yml \
  --env-file /path/to/legacy/.env
```

[User search cleanup](cmd/cleanup-user-search) previews obsolete user ID search tokens by default. Check the target database and preview before adding `-apply`. The CLI also accepts `-database openmeeting_v1` with `COHAVORA_MONGO_URI` or its fallback `OPENMEETING_MONGO_URI`. These variables take precedence over the configured URI.

```bash
go run ./cmd/cleanup-user-search -config config/server.yml
```

## Development

### Repository map

| Path | Responsibility |
| --- | --- |
| [cmd/cohavora-server](cmd/cohavora-server) | CLI, service wiring and process lifecycle |
| [internal/transport](internal/transport) | HTTP routers, middleware, WebSocket gateway and listeners |
| [internal/service](internal/service) | Auth, users, organizations, contacts, calls, meetings, agents and administration |
| [internal/dto](internal/dto) · [internal/events](internal/events) | Request and response types, room metadata, events and presence |
| [internal/repo](internal/repo) · [internal/infra](internal/infra) | MongoDB, Redis, LiveKit admission and push providers |
| [internal/pkg](internal/pkg) | JWT, passwords, errors, logging and metrics |
| [proto/wire](proto/wire) · [internal/wire](internal/wire) | Meeting notification schema and generated Go bindings |
| [tests/contract](tests/contract) | HTTP, WebSocket and Protobuf compatibility checks |

### Verification

The project targets zero upstream AGPL-3.0 code and zero `openimsdk/*` dependencies. The [clean-room check](scripts/check_cleanroom.py) scans source headers, code provenance markers and dependency licenses. Download the Go modules first. Use `python scripts/check_cleanroom.py --gomodcache /path/to/go/pkg/mod` for a custom cache.

```bash
go mod download
make cleanroom-check
make vet
make test
python -m unittest discover -s scripts -p "test_*.py"
```

The Python tests require PyYAML. If you change [meeting_notify.proto](proto/wire/meeting_notify.proto), install `protoc` and `protoc-gen-go` and run `make proto`. The [Makefile](Makefile) lists the underlying Go commands.

## License

[Apache License 2.0](LICENSE)
