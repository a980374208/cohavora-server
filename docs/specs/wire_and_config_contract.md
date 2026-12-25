# Wire & Configuration Contract

**Scope:** Clean-room specification of the LiveKit room data protobuf wire format (`NotifyMeetingData`), golden binary vector verification (`stream_operate_golden.json`), and unified single-file server configuration mapping (`config/server.yml`).

---

## 1. Protobuf Wire Contract: `NotifyMeetingData`

LiveKit room data messages are sent on topic `"system"` as raw serialized protobuf bytes of `openmeeting.meeting.NotifyMeetingData` (`proto3`).

### 1.1 Wire Schema & Exact Field Numbers

```protobuf
syntax = "proto3";
package openmeeting.meeting;

enum KickOffReason {
  DuplicatedLogin = 0;
  Offline         = 1;
  Logout          = 2;
}

message NotifyMeetingData {
  string operatorUserID = 1;
  oneof messageType {
    StreamOperateData  streamOperateData  = 2;
    MeetingHostData    meetingHostData    = 3;
    KickOffMeetingData kickOffMeetingData = 4;
  }
}

message StreamOperateData {
  repeated UserOperationData operation = 1;
}

message UserOperationData {
  string userID            = 1;
  BoolValue cameraOnEntry     = 2; // length-delimited submessage (0 bytes => false; {1: true} => true; absent => nil)
  BoolValue microphoneOnEntry = 3; // length-delimited submessage (0 bytes => false; {1: true} => true; absent => nil)
}

message MeetingHostData {
  // IMPORTANT: Field 1 is intentionally skipped/unused on the wire!
  string operatorNickname = 2;
  string userID           = 3;
  string hostType         = 4; // "host" | "coHost" | "cancelCoHost"
}

message KickOffMeetingData {
  string                 userID     = 1;
  string                 nickname   = 2;
  optional KickOffReason reasonCode = 3; // proto3 explicit presence (0=DuplicatedLogin, 1=Offline, 2=Logout)
  string                 reason     = 4;
}
```

### 1.2 Critical Wire Semantics

1. **`MeetingHostData` Skips Field 1:**
   - Field numbers are strictly `2` (`operatorNickname`), `3` (`userID`), `4` (`hostType`). There is NO field `1`. Re-numbering to `1/2/3` will break all desktop/mobile decoders.
2. **`UserOperationData` Fields 2 & 3 (`BoolValue` Presence Encoding):**
   - Because `google.protobuf.BoolValue` / `openim.protobuf.BoolValue` is a submessage `{ bool value = 1; }`:
     - **Absent (`nil`, no change)**: Tag `2` (`0x12`) or `3` (`0x1A`) MUST NOT appear on the wire.
     - **Explicit `false`**: Encoded as an empty length-delimited submessage of length `0`:
       - Field 2 (`cameraOnEntry = false`): `0x12 0x00`
       - Field 3 (`microphoneOnEntry = false`): `0x1A 0x00`
       *(In proto3, `bool value = 1` has default `false`, so `proto.Marshal` omits field 1 inside the submessage and writes a 0-byte payload.)*
     - **Explicit `true`**: Encoded as length `2` containing `{ field 1, varint 1 }`:
       - Field 2 (`cameraOnEntry = true`): `0x12 0x02 0x08 0x01`
       - Field 3 (`microphoneOnEntry = true`): `0x1A 0x02 0x08 0x01`
   - Decoders MUST preserve unknown protobuf fields inside `NotifyMeetingData`, `StreamOperateData`, `UserOperationData`, and `BoolValue` without failing (forward compatibility).
3. **`KickOffMeetingData` Field 3 (`optional KickOffReason`):**
   - MUST use `proto3 optional` (`*KickOffReason` / explicit presence) so that `DuplicatedLogin = 0` is explicitly written on the wire (`0x18 0x00`) when set, distinguishing an explicit `DuplicatedLogin` kick from an absent `reasonCode`.
   - Enum values: `0 = DuplicatedLogin`, `1 = Offline`, `2 = Logout`.

---

## 2. Golden Fixture Verification (`stream_operate_golden.json`)

- **Fixture Path:** [`docs/specs/fixtures/stream_operate_golden.json`](fixtures/stream_operate_golden.json)
- **Source Origin:** `Cohavora-private/tests/meeting/fixtures/stream_operate.json` (copied byte-for-byte)
- **Exact Byte Length:** `1268` bytes
- **SHA-256:** `3d3700bd1aa93837460ed32f6f77b461013e557ce50290d04bf4aa0719fcd7d1`

All 10 test cases encode `NotifyMeetingData{operatorUserID: "host", streamOperateData: {operation: [{userID: "member", ...}]}}` (`camera`/`microphone`: `-1 = nil`, `0 = false`, `1 = true`):

| Case | `camera` | `microphone` | `unknown` | Wire Bytes | Hex Payload |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 0 | `-1` | `-1` | `false` | 18 | `0a04686f7374120a0a080a066d656d626572` |
| 1 | `-1` | `0` | `false` | 20 | `0a04686f7374120c0a0a0a066d656d6265721a00` |
| 2 | `-1` | `1` | `false` | 22 | `0a04686f7374120e0a0c0a066d656d6265721a020801` |
| 3 | `0` | `-1` | `false` | 20 | `0a04686f7374120c0a0a0a066d656d6265721200` |
| 4 | `0` | `0` | `false` | 22 | `0a04686f7374120e0a0c0a066d656d62657212001a00` |
| 5 | `0` | `1` | `false` | 24 | `0a04686f737412100a0e0a066d656d62657212001a020801` |
| 6 | `1` | `-1` | `false` | 22 | `0a04686f7374120e0a0c0a066d656d62657212020801` |
| 7 | `1` | `0` | `false` | 24 | `0a04686f737412100a0e0a066d656d626572120208011a00` |
| 8 | `1` | `1` | `false` | 26 | `0a04686f737412120a100a066d656d626572120208011a020801` |
| 9 | `1` | `0` | `true` | 33 | `0a04686f737412160a140a066d656d626572120508019806071a00980607980607` |

*(In Case 9, unknown varint field `99 = 7` (`0x98 0x06 0x07`) is injected inside `BoolValue` field 2, inside `UserOperationData`, and at top-level `NotifyMeetingData`; encoders/decoders must round-trip Cases 0..8 byte-for-byte and decode Case 9 without error.)*

---

## 3. Configuration Mapping: 8 Legacy YAML Files -> `config/server.yml`

`cohavora-server` consolidates the legacy multi-binary YAML directory into a single `config/server.yml` (loaded via `gopkg.in/yaml.v3` + explicit environment variable overrides).

### 3.1 Retired Configuration Files (Removed)
- **`config/discovery.yml`** (`enable`, `etcd.rootDirectory`, `etcd.address`, `etcd.username`, `etcd.password`): **Retired.** In-process modular monolith calls eliminate etcd/gRPC service discovery.
- **`config/share.yml`** (`rpcRegisterName.user`, `rpcRegisterName.meeting`): **Retired.** No internal gRPC service names exist in a single binary.

### 3.2 Consolidated Mapping (`8 Active Legacy Files -> config/server.yml`)

| Legacy File & Key | `config/server.yml` Path | Default / Validation | Notes |
| :--- | :--- | :--- | :--- |
| **1. `openmeeting-api.yml`** | | | |
| *(Deployment mode)* | `server.environment` | `""` (`"production"` / `"prod"`) | Overridden via `COHAVORA_ENV` |
| `api.listenIP`, `api.ports[0]` | `server.public.listenIP`, `server.public.port` | `"0.0.0.0"`, `11102` | Public HTTP + WS listener |
| `trustedProxies` | `server.public.trustedProxies` | `[]` (+ env `COHAVORA_PUBLIC_TRUSTED_PROXIES`) | Gin `SetTrustedProxies` |
| `secret`, `token.secret` | `auth.publicToken.secret` | Required `>= 32` bytes (+ env `COHAVORA_PUBLIC_TOKEN_SECRET`) | Signing key (error if `< 32B`) |
| `token.previousSecrets` | `auth.publicToken.previousSecrets` | `[]` (each `>= 32` bytes) | Key rotation verification & grace AEAD |
| `token.accessExpireSeconds` | `auth.publicToken.accessExpireSeconds` | `7200` (2h) | Access JWT TTL |
| `token.refreshExpireDays` | `auth.publicToken.refreshExpireDays` | `30` | Sliding refresh TTL |
| `token.maxSessionLifetimeDays` | `auth.publicToken.maxSessionLifetimeDays` | `180` | Absolute session cap |
| `token.refreshGraceSeconds` | `auth.publicToken.refreshGraceSeconds` | `60` | Concurrent refresh replay grace |
| `token.accessVersionGraceSeconds` | `auth.publicToken.accessVersionGraceSeconds` | `30` | Previous `ver` acceptance window |
| **2. `openmeeting-rpc-user.yml`** | | | |
| `token.*` (merged with `openmeeting-api.yml`) | `auth.publicToken.*` | Same as above | Unified public token block |
| `token.maxActiveSessions` | `auth.publicToken.maxActiveSessions` | `{desktop: 1, mobile: 1, web: 2}` | Platform-group concurrency limits |
| `rpc.*`, `prometheus.ports` (`11110`, `21100`) | *(Removed RPC listener)* | `server.metrics.port: 21100` | Unified metrics server keeps `:21100` |
| **3. `openmeeting-admin-api.yml`** | | | |
| `api.listenIP`, `api.ports[0]` | `server.admin.listenIP`, `server.admin.port` | `"0.0.0.0"`, `11022` | Admin UI + `/admin/*` listener |
| `secret`, `expire` | `auth.adminToken.secret`, `auth.adminToken.expire` | `expire: 1` (days); secret `>= 32` bytes (+ env `COHAVORA_ADMIN_TOKEN_SECRET`; distinct from `auth.publicToken` in production) | Admin JWT signing key & TTL |
| `orgFounders` | `server.admin.orgFounders` | `[]` (+ env `OPENMEETING_ORG_FOUNDERS`) | CSV env supplement preserved |
| *(Public registration gate)* | `server.admin.allowPublicRegister` | `true` (`false` in prod; + env `COHAVORA_ALLOW_PUBLIC_REGISTER`) | Controls unauthenticated `POST /admin/user/register` |
| `trustedProxies` | `server.admin.trustedProxies` | `[]` (+ env `COHAVORA_ADMIN_TRUSTED_PROXIES`) | Admin Gin proxy trust |
| `prometheus.*` (`20114`) | *(Consolidated into `server.metrics.*`)* | `—` | Merged into `:21100` |
| **4. `openmeeting-rpc-meeting.yml`** | | | |
| `rpc.*`, `prometheus.*` (`11112`, `21101`) | *(Removed RPC listener; metrics merged)* | `—` | In-process meeting/call/agent service |
| `push.enable`, `push.timeoutSec` | `push.enable`, `push.timeoutSec` | `false`, `5` | Out-of-band mobile wake dispatcher |
| `push.mipush.*` (`enable`, `appSecret`, `packageName`, `endpoint`, `channelID`) | `push.mipush.*` | `com.cohavora.android` | Xiaomi MiPush provider |
| `push.fcm.*` (`enable`, `projectID`, `serviceAccountFile`, `serviceAccountJSON`, `tokenURI`, `endpointBase`) | `push.fcm.*` | `https://oauth2.googleapis.com/token`, `https://fcm.googleapis.com` | Firebase Cloud Messaging v1 provider |
| `push.webhook.*` (`enable`, `url`, `secret`) | `push.webhook.*` | `false` | Generic HMAC webhook wake provider |
| `push.hms/oppo/vivo/honor/apnsVoip/ohosPush.enable` | `push.<vendor>.enable` | `false` | Reserved vendor provider toggles |
| **5. `livekit.yml`** | | | |
| `url` | `livekit.url` | `["ws://127.0.0.1:17880"]` (+ env `COHAVORA_LIVEKIT_URL`) | External client signaling URLs (round-robin) |
| `apiKey`, `apiSecret` | `livekit.apiKey`, `livekit.apiSecret` | Required (+ env `COHAVORA_LIVEKIT_API_KEY`, `COHAVORA_LIVEKIT_API_SECRET`) | LiveKit API & webhook signing credentials |
| `innerURL` | `livekit.innerURL` | `"http://127.0.0.1:17883"` (+ env `COHAVORA_LIVEKIT_INNER_URL`) | Internal LiveKit Server Twirp/WS endpoint |
| `signalListen` | `livekit.signalListen` | `":17880"` | Protected signaling admission proxy listener |
| `signalVersions` | `livekit.signalVersions` | `["v0", "v1"]` | Enabled LiveKit signaling protocol families |
| `joinTokenExpireSeconds`, `emptyTimeoutSeconds` | `livekit.joinTokenExpireSeconds`, `livekit.emptyTimeoutSeconds` | `21600` (6h), `300` (5m) | Room & token defaults |
| **6. `mongodb.yml`** | | | |
| `uri`, `address`, `database`, `username`, `password`, `maxPoolSize`, `maxRetry` | `mongo.*` | `database: openmeeting_v1`, `maxPoolSize: 100`, `maxRetry: 10` (+ env `COHAVORA_MONGO_*`) | MongoDB driver connection |
| **7. `redis.yml`** | | | |
| `address`, `username`, `password`, `enablePipeline`, `clusterMode`, `db`, `maxRetry` | `redis.*` | `db: 0`, `maxRetry: 10` (+ env `COHAVORA_REDIS_ADDR`, `COHAVORA_REDIS_PASSWORD`) | Note: legacy `mapstructure:"storage"` vs YAML `db:` — clean-room accepts `db` (and alias `storage` if migrating) |
| **8. `log.yml`** | | | |
| `storageLocation`, `rotationTime`, `remainRotationCount`, `remainLogLevel`, `isStdout`, `isJson`, `isSimplify`, `withStack` | `log.*` | `isStdout: true`, `remainLogLevel: 4` | Structured `zap` logger configuration |
| *(Unified Prometheus)* | `server.metrics.enable`, `server.metrics.listenIP`, `server.metrics.port` | `true`, `"0.0.0.0"`, `21100` | Consolidates legacy `:21113`, `:20114`, `:21101`, `:21100` into single `:21100` `/metrics` |

### 3.3 Secret Validation & Environment Overrides
- Both `auth.publicToken` and `auth.adminToken` MUST pass `ValidateSigningSecrets()` at startup (every key in `[secret, previousSecrets...]` MUST be `>= 32` trimmed bytes, and production requires distinct public/admin signing secrets) before binding any HTTP socket.
- `OPENMEETING_ORG_FOUNDERS` environment variable (comma-separated accounts/userIDs) merges with `server.admin.orgFounders` from `config/server.yml`, while `COHAVORA_PUBLIC_TRUSTED_PROXIES` and `COHAVORA_ADMIN_TRUSTED_PROXIES` override `server.public.trustedProxies` and `server.admin.trustedProxies`.
- Legacy 8-file YAML configurations can be converted to `config/server.yml` via `scripts/migrate_legacy_config.py`, while `config/server.yml` is the canonical single configuration source.
