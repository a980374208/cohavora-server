# Storage Contract: MongoDB (`openmeeting_v1`) & Redis

**Scope:** Clean-room storage schema, index specification, and Redis key/channel contract derived from `openmeeting-server` (`HEAD 6ea8664`) to guarantee 100% database and cache compatibility across rolling upgrades and existing `openmeeting_v1` deployments.

---

## 1. MongoDB Database: `openmeeting_v1` (12 Collections)

### 1.1 `user`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `user_id` | `string` | 8-digit zero-padded string (e.g., `"00000001"`, or legacy `"10000"`) |
| `account` | `string` | Login account name |
| `nickname` | `string` | Display name |
| `password` | `string` | Bcrypt hash |
| `salt_value` | `string` | Legacy salt field (empty `""` for bcrypt) |
| `employee_no` | `string` (`omitempty`) | Immutable employee number (`E00001+`) |
| `email` | `string` (`omitempty`) | Email address |
| `phone` | `string` (`omitempty`) | Phone number |
| `job_title` | `string` (`omitempty`) | Job title (founder-managed, max 64 runes) |
| `signature` | `string` (`omitempty`) | Personal bio/signature (max 128 runes) |
| `avatar_url` | `string` (`omitempty`) | Avatar URL |
| `primary_dept_ids` | `[]string` (`omitempty`) | Active department IDs |
| `search_tokens` | `[]string` (`omitempty`) | Normalized lowercase tokens (account, nickname + CJK suffixes, employeeNo, email, jobTitle, deptNames; never `user_id`) |
| `status` | `int32` | `0` = active, `1` = disabled |
| `auth_epoch` | `int64` (`omitempty`) | Monotonic credential epoch incremented on password change / admin kick / status change |
| `updated_at` | `int64` (`omitempty`) | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{user_id: 1}` — `unique: true`
2. `{account: 1}` — `unique: true`, `partialFilterExpression: {account: {$type: "string", $gt: ""}}`
3. `{search_tokens: 1, status: 1}`
4. `{primary_dept_ids: 1, status: 1}`
5. `{employee_no: 1}` — `partialFilterExpression: {employee_no: {$type: "string", $gt: ""}}`
6. `{email: 1}` — `partialFilterExpression: {email: {$type: "string", $gt: ""}}`

---

### 1.2 `user_meta`
Sequence counter collection for monotonic `user_id` generation when `NextUserID` runs on MongoDB.
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `_id` | `string` | Fixed `"user_id_seq"` |
| `seq` | `int64` | Monotonic sequence counter (`$inc: {seq: 1}`; seeded from max numeric `user_id` on init) |

**Indexes:** Default `_id_` primary key only.

---

### 1.3 `user_sessions`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `session_id` | `string` | `"sess_<32-hex>"` |
| `user_id` | `string` | Owner `user_id` |
| `device_id` | `string` | Client device identifier |
| `device_name` | `string` (`omitempty`) | Device label |
| `app_version` | `string` (`omitempty`) | Client app version |
| `platform` | `string` | `"windows" \| "macos" \| "linux" \| "desktop" \| "android" \| "ios" \| "harmonyos" \| "mobile" \| "web" \| "unknown"` |
| `platform_group` | `string` | `"desktop" \| "mobile" \| "web" \| "unknown"` |
| `legacy_single_token` | `bool` (`omitempty`) | Retired legacy session marker |
| `refresh_token_hash` | `string` (`omitempty`) | Lowercase SHA-256 hex of active `rt_*` token |
| `prev_refresh_token_hash` | `string` (`omitempty`) | Previous rotated refresh token hash |
| `prev_rotated_at_ms` | `int64` (`omitempty`) | Timestamp of last rotation (ms) |
| `grace_until_ms` | `int64` (`omitempty`) | Refresh rotation grace window deadline (ms) |
| `token_version` | `int64` | Monotonic access token version (starts at `1`) |
| `current_ver_acked` | `bool` | Whether client has presented `token_version` |
| `unacked_rotations` | `int32` (`omitempty`) | Consecutive unacked rotations (max 2) |
| `user_auth_epoch` | `int64` | User `auth_epoch` snapshot at issuance/rotation |
| `access_jti` | `string` (`omitempty`) | Latest access JWT `jti` |
| `status` | `string` | `"active" \| "revoked" \| "expired"` |
| `revoked_reason` | `string` (`omitempty`) | `"duplicated_login" \| "logout" \| "password_changed" \| "account_disabled" \| "token_revoked" \| "reuse_detected" \| "admin_kick"` |
| `revoked_at_ms` | `int64` (`omitempty`) | Revocation timestamp (ms) |
| `created_at_ms` | `int64` | Creation timestamp (ms) |
| `last_active_at_ms` | `int64` | Last login/rotation timestamp (ms) |
| `last_ip` | `string` (`omitempty`) | Client IP |
| `max_expires_at_ms` | `int64` | Absolute max session lifetime deadline (ms, default 180d) |
| `expires_at_ms` | `int64` | Sliding refresh expiration deadline (ms, default 30d) |
| `expire_at` | `time.Time` | BSON Date used by MongoDB TTL cleanup |

**Indexes (`Indexes().CreateMany`):**
1. `{session_id: 1}` — `unique: true`
2. `{refresh_token_hash: 1}` — `unique: true`, `partialFilterExpression: {refresh_token_hash: {$type: "string", $gt: ""}}`
3. `{prev_refresh_token_hash: 1}` — `partialFilterExpression: {prev_refresh_token_hash: {$type: "string", $gt: ""}}`
4. `{user_id: 1, status: 1, platform_group: 1, last_active_at_ms: 1}`
5. `{user_id: 1, device_id: 1, status: 1}`
6. `{expire_at: 1}` — **TTL `expireAfterSeconds: 604800` (7 days after `expire_at`)**

---

### 1.4 `meeting`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `invite_key_confirmation_required` | `bool` (`omitempty`) | `true` once E2EE invitation key confirmation is enforced |
| `e2ee_required` | `*bool` (`omitempty`) | Tri-state policy (`nil` = unknown/legacy, `false`, `true`) |
| `meeting_id` | `string` | 9-digit zero-padded string (e.g., `"000000001"`) |
| `meeting_type` | `string` (`omitempty`) | `""` or `"direct_call"` |
| `title` | `string` | Meeting title |
| `scheduled_time` | `int64` | Unix seconds |
| `meeting_duration` | `int64` | Duration in seconds |
| `password` | `string` | Join password (never leaked into LiveKit room metadata) |
| `creator_user_id` | `string` | Creator audit ID (immutable across host transfers) |
| `status` | `string` | `"Scheduled" \| "In-Progress" \| "Completed"` |
| `start_time` | `int64` | Unix seconds |
| `time_zone` | `string` | IANA time zone |
| `end_date` | `int64` | Repeat end date (Unix seconds) |
| `repeat_times` | `int32` | Repeat count |
| `repeat_type` | `string` | `"None" \| "Daily" \| "Weekly" \| "WeekDay" \| "Monthly" \| "Custom"` |
| `uint_type` | `string` | `"Day" \| "Week" \| "Month"` (when `repeat_type == "Custom"`) |
| `interval` | `int32` | Custom repeat interval |
| `repeat_day_of_week` | `[]int32` | Sorted `DayOfWeek` (`0..6`) |
| `setting` | `string` | JSON string of `MeetingSetting` (forward-compatible key-preserving patch on update) |
| `invitee_user_ids` | `[]string` (`omitempty`) | Booked invitees / direct call callee |

**Indexes (`Indexes().CreateMany`):**
1. `{meeting_id: 1}` — `unique: true`
2. `{creator_user_id: 1, status: 1}`
3. `{invitee_user_ids: 1, status: 1, scheduled_time: 1}`

---

### 1.5 `push_device_tokens`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `user_id` | `string` | Owner `user_id` |
| `device_id` | `string` | Device ID |
| `platform` | `string` | `"android" \| "ios" \| "ohos"` |
| `provider` | `string` | `"mipush" \| "fcm" \| "hms" \| "oppo" \| "vivo" \| "honor" \| "apns_voip" \| "ohos_push" \| "webhook"` |
| `token` | `string` | Vendor push device token |
| `app_id` | `string` (`omitempty`) | App/bundle ID |
| `sandbox` | `bool` (`omitempty`) | Sandbox environment flag |
| `updated_at_ms` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{device_id: 1, provider: 1}` — `unique: true`
2. `{user_id: 1}`
3. `{provider: 1, token: 1}`

*(Ownership invariant: `Upsert` deletes any other rows matching `(provider, token)` with different `device_id` or `user_id` before upserting `(device_id, provider)`.)*

---

### 1.6 `org_department`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `dept_id` | `string` | `"dept_<16-hex>"` |
| `dept_code` | `string` (`omitempty`) | Immutable department code (`D00001+`) |
| `parent_id` | `string` | Parent `dept_id` (`""` for root) |
| `name` | `string` | Department display name (1..64 runes) |
| `ancestor_path` | `string` | Canonical materialized path (`"/"` for root, `"/root_id/sub_id/"` for descendants) |
| `sort_order` | `int32` | Display order |
| `member_visibility` | `string` | `""` (inherit org default), `"all"`, `"own_dept"` |
| `version` | `int64` | Tree snapshot version |
| `updated_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{dept_id: 1}` — `unique: true`
2. `{parent_id: 1, sort_order: 1}`
3. `{ancestor_path: 1}`

---

### 1.7 `user_department_member`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `dept_id` | `string` | Department ID |
| `user_id` | `string` | User ID |
| `is_leader` | `bool` | Department leader flag |
| `sort_order` | `int32` | Display sort order |
| `updated_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{dept_id: 1, sort_order: 1, user_id: 1}`
2. `{user_id: 1, dept_id: 1}` — `unique: true`

---

### 1.8 `org_meta`
Singleton metadata, sequence counters, settings, and WAL journal collection (no extra secondary indexes beyond `_id_`).

**Document `_id` Variants & BSON Fields:**
| `_id` | BSON Fields | Purpose |
| :--- | :--- | :--- |
| `"org_tree_meta"` | `_id: string`, `version: int64`, `updated_at: int64` | Authoritative organization tree version |
| `"org_settings_meta"` | `_id: string`, `org_tree_member_counts: bool`, `cross_department_profile_details: *bool`, `member_visibility: string`, `updated_at: int64` | Org-wide privacy & display settings (`cross_department_profile_details` defaults to `true` when `nil`/absent; `member_visibility` defaults to `"all"`) |
| `"org_code_meta"` | `_id: string`, `code: string`, `updated_at: int64` | Immutable organization code (`O00001+`) |
| `"org_code_seq"` | `_id: string`, `seq: int64`, `updated_at: int64` | Sequence for `O%05d` |
| `"dept_code_seq"` | `_id: string`, `seq: int64`, `updated_at: int64` | Sequence for `D%05d` |
| `"emp_no_seq"` | `_id: string`, `seq: int64`, `updated_at: int64` | Sequence for `E%05d` |
| `"pending_org_write"` | `_id: string`, `key: string`, `plan: []byte` | Gzip-compressed JSON WAL `orgWritePlan` for standalone Mongo crash recovery |

---

### 1.9 `org_employee_record`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `record_id` | `string` | UUID or `"emprec_<16-hex>"` |
| `org_code` | `string` (`omitempty`) | Organization code (`O00001+`) |
| `employee_no` | `string` | Immutable, never-reused employee number (`E00001+`) |
| `user_id` | `string` | User ID |
| `account` | `string` | Account snapshot |
| `nickname` | `string` | Nickname snapshot |
| `job_title` | `string` (`omitempty`) | Job title snapshot |
| `dept_names` | `[]string` (`omitempty`) | Department name snapshot |
| `status` | `int32` | `1` = active, `2` = removed |
| `joined_at` | `int64` | Unix milliseconds |
| `removed_at` | `int64` (`omitempty`) | Unix milliseconds |
| `removed_reason` | `string` (`omitempty`) | Removal reason (max 300 runes) |
| `removed_by_user_id` | `string` (`omitempty`) | Founder user ID |
| `removed_by_account` | `string` (`omitempty`) | Founder account |
| `updated_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{record_id: 1}` — `unique: true`
2. `{employee_no: 1}` — `unique: true`
3. `{user_id: 1, joined_at: -1}`
4. `{status: 1, updated_at: -1}`

---

### 1.10 `contact_relation`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `owner_user_id` | `string` | Relation owner |
| `target_user_id` | `string` | Target contact user |
| `remark` | `string` | Alias/remark |
| `is_favorite` | `bool` | Starred flag |
| `is_blocked` | `bool` | Blocklist flag |
| `group_ids` | `[]string` | Assigned `contact_group.group_id`s |
| `source_type` | `int32` | `1` = org colleague, `2` = personal add, `3` = block-only |
| `created_at` | `int64` | Unix milliseconds |
| `updated_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{owner_user_id: 1, target_user_id: 1}` — `unique: true`
2. `{owner_user_id: 1, is_blocked: 1, is_favorite: 1}`
3. `{owner_user_id: 1, updated_at: 1}`

---

### 1.11 `contact_group`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `group_id` | `string` | Group identifier |
| `owner_user_id` | `string` | Owner user ID |
| `name` | `string` | Group display name |
| `sort_order` | `int32` | Sort order |
| `updated_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{group_id: 1}` — `unique: true`
2. `{owner_user_id: 1, sort_order: 1}`

---

### 1.12 `contact_request`
**Document Fields (BSON):**
| BSON Field | Type | Notes |
| :--- | :--- | :--- |
| `request_id` | `string` | Request identifier |
| `from_user_id` | `string` | Requester user ID |
| `to_user_id` | `string` | Recipient user ID |
| `greeting` | `string` | Request greeting text |
| `status` | `int32` | `0` = pending, `1` = accepted, `2` = rejected, `3` = accepting (CAS lock state) |
| `created_at` | `int64` | Unix milliseconds |
| `handled_at` | `int64` | Unix milliseconds |

**Indexes (`Indexes().CreateMany`):**
1. `{request_id: 1}` — `unique: true`
2. `{to_user_id: 1, status: 1, created_at: -1}`
3. `{to_user_id: 1, created_at: -1}`
4. `{from_user_id: 1, created_at: -1}`
5. `{from_user_id: 1, to_user_id: 1, status: 1}`

---

## 2. Redis Key Prefixes & Pub/Sub Channels

### 2.1 Active Keys

| Key Pattern | Value Type / Format | TTL | Purpose & Cluster Note |
| :--- | :--- | :--- | :--- |
| `om:auth:sess:<sessionID>` | JSON `SessionCacheEntry` (`uid, did, plat, pg, legacySingleToken, ver, acked, ep, status, reason, prevVerGraceUntilMs, expMs`) | `max(24h, accessTTL+10m)` capped at remaining refresh TTL (min `1m`); or `accessTTL+10m` tombstone on revoke | Hot-path access token validation cache (`MGET` in standalone, `Pipeline GET` in Cluster) |
| `om:auth:user_epoch:<userID>` | JSON `UserEpochEntry` (`ep, status`) | `24h` | Cached user `auth_epoch` & account `status` |
| `om:auth:refresh_grace:<prevRtHash>` | Base64(AES-256-GCM(`RefreshGracePayload`)) using `SHA256(secret+":om-refresh-grace-v1")` | `refreshGraceSeconds` (`60s`) | Idempotent refresh rotation grace replay (`PreviousSecrets` supported for decryption) |
| `om:auth:refresh_lock:<sessionID>` / `om:auth:refresh_lock:login:<userID>:<platformGroup>` | Lock owner UUID (`SETNX` + Lua CAS release) | `30s` (default `5s`) | Serializes concurrent refresh rotations and platform-group login eviction |
| `om:admin:token:<userID>` | Raw admin JWT string | `adminToken.Expires` (`24h`) | Isolated admin session token store (never collides with client sessions) |
| `om:rl:refresh:k:<fineKey>` | Integer counter (Lua `INCR` + `PEXPIRE`) | `60s` | Per-device / per-token-prefix refresh rate limiter (`10/min`) |
| `om:rl:refresh:ip:<clientIP>` | Integer counter (Lua `INCR` + `PEXPIRE`) | `60s` | Per-IP NAT headroom refresh rate limiter (`600/min`) |
| `cohavora:cache:user:<userID>` | Cache-aside JSON `model.User` | `12h` (randomized ±20%) | User cache by `user_id` (namespaced away from legacy `rockscache` HASH keys for safe cutover/rollback) |
| `cohavora:cache:user_account:<account>` | Cache-aside JSON `model.User` | `12h` (randomized ±20%) | User cache by `account` (isolated from `USER_ACCOUNT_INFO:*` HASH keys) |
| `GENERATE_USER_ID_KEY` | Integer counter (`INCR`, `%08d`) | Persistent | Fallback user ID sequence when Mongo `NextUserID` unavailable |
| `cohavora:cache:meeting:<meetingID>` | Cache-aside JSON `model.MeetingInfo` | `12h` (randomized ±20%) | Meeting info cache (isolated from `MEETING_INFO:*` HASH keys) |
| `GENERATE_MEETING_ID_KEY` | Integer counter (`INCR`, `%09d`) | Persistent | Monotonic 9-digit meeting ID sequence |
| `om:meeting:patrol_lock` | `"1"` (`SETNX`) | `50s` | Distributed lock for 60s meeting status patrol |
| `om:meeting:solo_since:<meetingID>` | Unix seconds string (`SETNX`) | `10m` | `direct_call` 120s solo participant grace timer *(note unused constant `om:meeting:direct_solo:` in legacy `cachekey/session.go`)* |
| `om:meeting:participant_session:<meetingID>:<userID>` | `sessionID` string | `24h` | Binds active room participation & E2EE key-confirmed invitation to a specific auth `sessionID` |
| `meeting:agent:lock:<meetingID>` | Random hex lock token (`SETNX` + Lua CAS release) | `5s` | Distributed lock serializing AI agent token claims per room |
| `meeting:agent:pending:<meetingID>` | JSON `pendingAgentClaim` | `6s` | Short-lived pending AI agent claim window prior to LiveKit join |
| `om:lk:admission:<sha256(len(room)+":"+room+identity)>` | Generation UUID or `"blocked:<uuid>"` | `30d` | LiveKit signaling ticket generation & kick revocation state |
| `om:lk:admission:<hash>:lock` | Owner UUID (`SETNX` + Lua CAS release) | `20s` | Serializes LiveKit signaling ticket verification against participant kick |
| `om:lk:webhook:evt:<eventID>` | `"1"` (`SETNX`) | `5m` | Webhook event ID deduplication |
| `om:lk:webhook:ts:<roomName>:<identity>` | `"<createdAt>:<event>"` (Lua CAS) | `600s` | Out-of-order LiveKit webhook monotonic timestamp guard |
| `om:call:<kind>:<id>` *(standalone)* / `om:{call}:<kind>:<id>` *(Cluster hash-tag)* | See sub-kinds below | `60s` (`30s` post-terminal) | Kinds: `active:<userID>` -> `callID`; `session:<callID>` -> JSON `CallSessionDTO`; `caller_session:<callID>` -> `sessionID`; `key_confirmation:<callID>` -> JSON `inviteKeyState` |
| `om:evt:seq:<userID>` *(Cluster: `om:evt:{<hex(userID)>}:seq`)* | `int64` counter (`INCR`) | `7d` | Per-user monotonic durable event sequence |
| `om:evt:inbox:<userID>` *(Cluster: `om:evt:{<hex(userID)>}:inbox`)* | `ZSET` (score=`seq`, member=JSON `Envelope`) | `7d` | Bounded 500-event durable sync inbox (`ZREMRANGEBYRANK 0 (-501)`) |
| `om:presence:conns:<userID>` | `HASH` (`connID` -> JSON `{gatewayId, sessionId, manualState, updatedMs}`) | `45s` | Active WS connection presence entries (stale > `55s`) |
| `om:presence:meeting:<userID>` | Active `meetingID` string (Lua CAS clear & renew) | `4h` | Active `in_meeting` presence override (renewed and reconciled against LiveKit by `PatrolOnce`, never blindly renewed on WS `ping`) |
| `om:presence:in_meeting_index` | `HASH` (`userID` -> `"<meetingID>\|<updatedMs>"`, single-key Lua CAS clear) | none | Tracks active/legacy `in_meeting` users for `PatrolOnce` reconciliation and non-invited participant cleanup |

### 2.2 Redis Pub/Sub Channels (Including 16-Shard User Event Bus)

| Channel Pattern | Fan-out / Payload | Notes |
| :--- | :--- | :--- |
| `om:pubsub:user:shard:<0..15>` | JSON `{"userID": string, "envelope": Envelope}` | **16-shard user event channels**: shard = `FNV-1a_32(userID) % 16`. Every WS gateway subscribes to all 16 shard channels (`0..15`) instead of per-user `SUBSCRIBE` |
| `om:pubsub:presence` | JSON `PresenceRecord` (`{userID, status, meetingID?, updatedAtMs}`) | Published on presence transitions; fanned out by gateways to local `watchers[userID]` |
| `om:pubsub:org` | JSON `Envelope` (`type: "org.tree_updated"`, `payload: {treeVersion}`) | Broadcast to all connected WS clients |

### 2.3 Dead / Deprecated Keys (Remove in Clean-Room)
- `USER_GLOBAL_RECV_MSG_OPT_KEY:` (legacy `pkg/common/cachekey/user.go` & dead method `getUserGlobalRecvMsgOptKey` in `pkg/common/storage/cache/redis/user.go`) — leftover OpenIM IM message setting key, never read or written. **Remove completely.**
- `ONLINE_STATUS:` (unused constant `olineStatusKey` in `pkg/common/storage/cache/redis/user.go`) — superseded by `om:presence:conns:<userID>`. **Remove completely.**
- `om:pubsub:user:<userID>` (`UserPubSubChannel` helper in `pkg/events/events.go`) — superseded by the 16-shard channels `om:pubsub:user:shard:<0..15>`.
