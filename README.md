# cohavora-server

Clean-room, stateless Go modular monolith backend for Cohavora, licensed under the Apache License 2.0.

## Architecture

- Single stateless Go binary exposing four external ports:
  - `:11102` — Public HTTP API & `/ws/events` WebSocket gateway (+ `/healthz`, `/readyz`)
  - `:11022` — Embedded Admin Console & organization management HTTP API
  - `:17880` — Protected LiveKit signaling admission reverse proxy
  - `:21100` — Unified Prometheus `/metrics` endpoint
- Zero upstream AGPL-3.0 code lineage and zero `openimsdk/*` dependencies.
- Preserves full wire and storage compatibility with Windows, Android, and HarmonyOS clients, MongoDB (`openmeeting_v1`), Redis, and LiveKit Server.

## Quick Start

```bash
python scripts/check_cleanroom.py
go build -trimpath -o out/cohavora-server ./cmd/cohavora-server
go test -count=1 ./...
```
