# HTTP & WebSocket Black-Box Contract

**Scope:** Clean-room specification for `cohavora-server` (modular monolith consolidating the former `openmeeting-api`, `openmeeting-admin-api`, `openmeeting-rpc-user`, and `openmeeting-rpc-meeting` surfaces).

---

## 1. Listeners & Port Surface

| Port | Role | Route Count | Auth Model |
| :--- | :--- | :--- | :--- |
| `:11102` | Public Business HTTP API, WebSocket Event Gateway, LiveKit Webhook, Desktop i18n Bundles, Health Probes | 48 business routes + 2 health probes (`/healthz`, `/readyz`) | Per-route (`CheckToken`, `CheckTokenWS`, LiveKit Webhook JWT, or public + rate-limited) |
| `:11022` | Admin Console Web UI & Organization Management HTTP API | 19 routes (3 static UI + 2 public auth + 14 founder-only) | `RequireFounder` (allowlisted `orgFounders` + isolated `om:admin:token:<userID>` JWT) |
| `:17880` | Protected LiveKit Signaling Admission Reverse Proxy | 4 endpoints (2 families + `/validate` + `OPTIONS` preflight) | LiveKit HS256 JWT + Redis admission generation lock (`om:lk:admission:<hash>`) |
| `:21100` | Unified Prometheus Scrape Endpoint | 1 endpoint (`GET /metrics`) | Unauthenticated metrics scrape (bind/firewall protected in production) |

> Total HTTP/WS routes preserved across `:11102` and `:11022`: **48 + 19 = 67**, plus **2** probe endpoints (`/healthz`, `/readyz`) on `:11102`, **4** signaling proxy endpoints on `:17880`, and **1** metrics endpoint on `:21100`.

---

## 2. Common HTTP Headers, CORS & Body Limits

### 2.1 Request Headers
- `Content-Type`: `application/json; charset=utf-8` (for JSON POST routes; `multipart/form-data` with field `data` for `/admin/user/import/json` and `/admin/user/import/xlsx`).
- `token`: User access JWT on `:11102` authenticated routes and `GET /ws/events`. On `:11022` founder-only routes, accepted from `token` header OR `Authorization: Bearer <adminToken>` (with `token` taking precedence if non-empty).
- `operationID`: Request correlation ID propagated across request context/logs.
  - On `:11102`, if omitted on `GET /ws/events` or `POST /webhook/livekit`, the server synthesizes `srv-<12-char-uuid-prefix>`.
  - On `:11022` `/admin/*` routes, if omitted or whitespace, the server synthesizes `adm-<12-char-uuid-prefix>`.
- `X-Meeting-E2EE-Required`: Optional header accepted ONLY on meeting creation (`POST /meeting/book_meeting`, `POST /meeting/create_immediate_meeting`).
  - Allowed literal values: `"true"` or `"false"`, or omitted/empty (`nil`, unknown policy).
  - Any other non-empty string fails immediately with `errCode = 1001` (`ArgsError`).
  - Join/token/query endpoints NEVER accept this header as policy override; they project the persisted policy state.

### 2.2 CORS Policy
- `:11102`: Standard permissive CORS middleware (`Access-Control-Allow-Origin: *`, `Access-Control-Allow-Headers`, `Access-Control-Allow-Methods`, `OPTIONS` short-circuit).
- `:11022`: `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Headers: *`, `Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS`, `Access-Control-Expose-Headers: Content-Length, Content-Type`; `OPTIONS` returns `204 No Content`.
- `:17880` (`/rtc/validate`, `/rtc/v1/validate` `OPTIONS`): `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Methods: GET`, `Access-Control-Allow-Headers: Authorization`, status `204 No Content`.

### 2.3 Max Request Body Limits
- Auth mutation endpoints (`POST /user/login`, `POST /user/refresh_token`, `POST /user/update_user_password`): `64 KiB` (`65536` bytes).
- Organization paginated user query (`POST /admin/org/users/query`): `4 MiB` (`4194304` bytes).
- Organization snapshot / compact commit (`POST /admin/org/apply`, `POST /admin/org/commit`): `8 MiB` (`8388608` bytes).

---

## 3. Response Envelopes & Error Format

### 3.1 Standard JSON Envelope (HTTP `200 OK` on business/validation errors)
```json
{
  "errCode": 0,
  "errMsg": "",
  "errDlt": "",
  "data": {}
}
```
- Success: `errCode = 0`, `errMsg = ""`, `errDlt = ""`, `data` contains the endpoint payload (omitted or `null` when handler returns `nil`).
- Standard `apiresp` errors return HTTP `200 OK` with non-zero `errCode`, short `errMsg`, and optional diagnostic `errDlt`.
- Special non-200 HTTP JSON responses preserved from the gateway:
  - **Rate limit exceeded**: HTTP `429 Too Many Requests`, body `{"errCode": 429, "errMsg": "too many requests, please try again later"}` (or `"too many refresh requests, please try again later"`).
  - **Organization optimistic lock conflict** (`/admin/org/apply`, `/admin/org/commit`): HTTP `409 Conflict`, body `{"errCode": 409, "errMsg": "组织架构已被其他操作更新，请刷新后重试。"}`.
  - **Auth backend outage on `CheckToken`** (non-auth-rejection error such as DB/Redis/RPC outage): HTTP `503 Service Unavailable`, body `{"errCode": 500, "errMsg": "authentication service temporarily unavailable"}`.
  - **Admin `RequireFounder` rejections**:
    - Missing/invalid/expired/unregistered admin token: HTTP `401 Unauthorized`, `{"errCode": 1502, "errMsg": "..."}`.
    - No founders configured, disabled account, `authEpoch` mismatch, or non-founder user: HTTP `403 Forbidden`, `{"errCode": 1002, "errMsg": "..."}`.
  - **Conflict on `POST /meeting/request_agent_token`** (when an agent is already online and `forceTakeover == false`): HTTP `200 OK` with `errCode = 200005`, `errMsg = "An online agent already exists in this meeting room."`, `data = {"meetingID": ..., "existingAgent": ...}`.

### 3.2 WebSocket Handshake Error Mapping (`GET /ws/events`)
`CheckTokenWS` never returns HTTP `200 OK` on authentication failure. It sets two response headers and returns HTTP `401` or `503` so WS clients distinguish recoverable access token expiry from permanent kick/revocation vs transient backend outage:

- Headers on `401 Unauthorized`:
  - `X-Api-Status-Code`: `<wsCode>`
  - `X-Api-Message`: `<wsMsg>`
- Body on `401 Unauthorized`:
  ```json
  {
    "code": "<wsCode>",
    "errCode": 1501,
    "message": "<wsMsg>"
  }
  ```
- Mapping table:

| Internal Error Code | HTTP Status | `X-Api-Status-Code` (`code`) | `X-Api-Message` (`message`) |
| :--- | :--- | :--- | :--- |
| `1501` (`TokenExpiredError`) | `401` | `token_expired` | `access token expired` |
| `100010` (`KickOffMeetingError`) | `401` | `duplicated_login` | `session replaced by another login` |
| `100012` (`AccountDisabledError`) | `401` | `account_disabled` | `account has been disabled` |
| `100013` (`PasswordChangedError`) | `401` | `password_changed` | `password changed, please login again` |
| `100015` (`RefreshTokenExpiredError`) | `401` | `refresh_expired` | `session expired, please login again` |
| `100014` (`SessionRevokedError`), `100016` (`RefreshTokenReuseError`), `100011` (`RefreshTokenInvalidError`) | `401` | `token_revoked` | `session has been revoked` |
| `1001`, `100004`, `1502..1507`, other auth rejections | `401` | `token_invalid` | `invalid or expired token` |
| Non-auth backend outage (DB/Redis/RPC unavailable) | `503` | `service_unavailable` | `authentication service temporarily unavailable` |

*(Note: On HTTP `503`, both `X-Api-Status-Code` and `X-Api-Message` headers are omitted; only the JSON body `{"code": "service_unavailable", "message": "authentication service temporarily unavailable"}` is returned.)*

---

## 4. Rate Limits

| Limiter | Scope / Applied Routes | Algorithm & Limits | Backing Store | Bucket Cap |
| :--- | :--- | :--- | :--- | :--- |
| `loginLimiter` | `POST /user/login` | Fixed window IP limiter: **120 req / 1 min** per client IP (`c.ClientIP()` / `RemoteAddr`) | In-memory | `65536` buckets (fail closed on full non-expired table) |
| `refreshLimiter` | `POST /user/refresh_token` | `DualBucketLimiter`: **10 req / 1 min** per fine key (`deviceID`, else first 16 hex chars of `SHA256(refreshToken)`) AND **600 req / 1 min** per client IP | Redis atomic Lua `INCR` + `PEXPIRE` (`om:rl:refresh:k:<id>`, `om:rl:refresh:ip:<ip>`), falling back to in-memory | `65536` in-memory buckets |
| `adminAuthLimiter` | `POST /admin/login`, `POST /admin/user/register` | Fixed window IP limiter: **20 req / 1 min** per client IP | In-memory | `65536` buckets |
| `i18nDownloadLimiter` | `GET /downloads/i18n/*` (only mounted when `server.public.i18nDir` is non-empty) | Fixed window IP limiter: **120 req / 1 min** per client IP | Redis atomic Lua with in-memory fallback | `65536` in-memory buckets |

---

## 5. Frozen Error Code Catalog (44 Active Error Codes)

The wire error codes below are frozen across Windows, Android, HarmonyOS, and server contracts.

### 5.1 General, Transport & Token Codes (18 codes)

| Code | Name | Source | Category / Meaning |
| :--- | :--- | :--- | :--- |
| `500` | `ServerInternalError` | `servererrs` & `tools/errs` | Internal server / dependency failure |
| `1000` | `UnknownCode` | `servererrs` | Fallback when parsed error code is `0` / unknown |
| `1001` | `ArgsError` | `servererrs` & `tools/errs` | Invalid or missing request argument / header |
| `1002` | `NoPermissionError` | `tools/errs` | Insufficient permission / founder or owner mismatch |
| `1003` | `DuplicateKeyError` | `tools/errs` | Unique constraint / duplicate resource |
| `1004` | `RecordNotFoundError` | `tools/errs` | Target entity/meeting/track/record not found |
| `1101` | `UserIDNotFoundError` | `servererrs` | Target `userID` does not exist |
| `1102` | `RegisteredAlreadyError` | `servererrs` | Legacy alias for account already registered |
| `1501` | `TokenExpiredError` | `tools/errs` | Access JWT expired (`exp` in past) |
| `1502` | `TokenInvalidError` | `tools/errs` | Access JWT signature invalid / session missing or malformed |
| `1503` | `TokenMalformedError` | `tools/errs` | JWT structure malformed |
| `1504` | `TokenNotValidYetError` | `tools/errs` | JWT `nbf` not yet valid or missing required claim |
| `1505` | `TokenUnknownError` | `tools/errs` | Unrecognized JWT validation failure |
| `1506` | `TokenKickedError` | `tools/errs` | Upstream token kicked sentinel |
| `1507` | `TokenNotExistError` | `tools/errs` | Token missing from expected store |
| `900002` | `DatabaseError` | `servererrs` | MongoDB / Redis persistence failure |
| `900004` | `NetworkError` | `servererrs` | Network / lock contention / RPC transport failure |
| `900007` | `DataError` | `servererrs` | Data corruption / serialization error |

### 5.2 Auth & Multi-Device Session Codes (11 codes)

| Code | Name | Source | Category / Meaning |
| :--- | :--- | :--- | :--- |
| `100001` | `HasRegistered` | `servererrs` | Account already registered (`ErrRegisteredAlready`) |
| `100002` | `PasswordErr` | `servererrs` | Wrong password or account |
| `100003` | `NotFoundAccountErr` | `servererrs` | Account / user not found |
| `100004` | `NotFoundUserTokenErr` | `servererrs` | User token not found |
| `100010` | `KickOffMeetingError` | `servererrs` | Session replaced by duplicated login in same platform group |
| `100011` | `RefreshTokenInvalidError` | `servererrs` | Refresh token unknown, stale, or device/platform mismatched |
| `100012` | `AccountDisabledError` | `servererrs` | Account disabled by administrator (`status == 1`) |
| `100013` | `PasswordChangedError` | `servererrs` | `authEpoch` mismatch after password change / admin bump |
| `100014` | `SessionRevokedError` | `servererrs` | Session logged out, admin-kicked, revoked, or legacy session retired |
| `100015` | `RefreshTokenExpiredError` | `servererrs` | Session refresh TTL or max session lifetime exceeded |
| `100016` | `RefreshTokenReuseError` | `servererrs` | Refresh token reuse detected (session family revoked) |

### 5.3 Meeting & AI Agent Codes (6 codes)

| Code | Name | Source | Category / Meaning |
| :--- | :--- | :--- | :--- |
| `200001` | `MeetingUserLimitError` | `servererrs` | User is already active in another meeting |
| `200002` | `MeetingPasswordError` | `servererrs` | Incorrect meeting password |
| `200003` | `MeetingAuthCheckError` | `servererrs` | Meeting locked, missing admission, or non-host/co-host operation |
| `200004` | `MeetingCompleteError` | `servererrs` | Meeting already completed / expired and cannot start or update |
| `200005` | `MeetingAgentAlreadyOnlineError` | `servererrs` | Room already has an online AI agent (`forceTakeover == false`) |
| `200006` | `MeetingAgentClaimBusyError` | `servererrs` | Concurrent AI agent claim lock busy |

### 5.4 Contact & Organization Codes (5 codes)

| Code | Name | Source | Category / Meaning |
| :--- | :--- | :--- | :--- |
| `300001` | `ContactBlockedError` | `servererrs` | Target user blocked the caller/sender |
| `300002` | `ContactRequestNotFoundError` | `servererrs` | Contact request not found |
| `300003` | `ContactRequestAlreadyHandledError` | `servererrs` | Contact request already accepted/rejected |
| `300004` | `ContactNotFoundError` | `servererrs` | Contact relation not found |
| `300005` | `DepartmentNotFoundError` | `servererrs` | Organization department not found |

### 5.5 1v1 Call & Invitation Signaling Codes (4 codes)

| Code | Name | Source | Category / Meaning |
| :--- | :--- | :--- | :--- |
| `310001` | `CallBusyError` | `servererrs` | Caller or callee busy in another call or active meeting |
| `310002` | `CallNotFoundError` | `servererrs` | Call session not found, expired, or LiveKit room instance changed |
| `310003` | `CallAlreadyEndedError` | `servererrs` | Call already transitioned out of `ringing` state |
| `310004` | `CallPermissionDeniedError` | `servererrs` | Caller/callee role mismatch or E2EE invite key confirmation failed |

> **Non-error / Legacy / HTTP-inline Constants (Outside the 44 active error codes):**
> - `0` (`NoError`): Success status sentinel.
> - `1201` (`GroupIDNotFoundError`), `1202` (`GroupIDExisted`): Unused OpenIM IM group constants from `servererrs/code.go` (do not emit; kept out of the 44 active codes).
> - `409` (`http.StatusConflict`), `429` (`http.StatusTooManyRequests`): HTTP status codes echoed in `errCode` on `/admin/org/*` optimistic conflict and rate-limiter rejections respectively.

---

## 6. Complete Route Inventory (64 Legacy + 2 Health + 4 Proxy + 1 Metrics)

### 6.1 `:11102` Public Business HTTP & WS Surface (48 + 2 routes)

#### Health Probes (2 new routes)
| # | Method | Path | Auth | Notes |
| :--- | :--- | :--- | :--- | :--- |
| H1 | `GET` | `/healthz` | None | Process liveness probe (`200 OK`) |
| H2 | `GET` | `/readyz` | None | Dependency readiness probe (`200 OK` if MongoDB + Redis reachable; `503` otherwise) |

#### `/user` Group (11 routes)
| # | Method | Path | Auth / Limiter | Request / Response Contract |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `POST` | `/user/login` | Public + `loginLimiter` (120/min/IP) | Body (`<=64KiB`): `{account, password, deviceID (req), platform, deviceName, appVersion}`. Resp: `{userID, accessToken, refreshToken, sessionID, nickname, tokenVersion, accessTokenExpiresAtMs, refreshTokenExpiresAtMs, serverTimeMs, activeSessions}`. |
| 2 | `POST` | `/user/refresh_token` | Public + `refreshLimiter` (10/min key, 600/min IP) | Body (`<=64KiB`): `{refreshToken, deviceID (req), platform}`. Resp: `{accessToken, refreshToken, sessionID, tokenVersion, accessTokenExpiresAtMs, refreshTokenExpiresAtMs, serverTimeMs}`. |
| 3 | `POST` | `/user/sessions` | `CheckToken` | Empty body. Resp: `{sessions: [SessionDTO]}` sorted current -> online -> `lastActiveAtMs` desc. |
| 4 | `POST` | `/user/revoke_session` | `CheckToken` | Body: `{sessionID}`. Revokes own session; kicks WS + cleans meetings. Resp: `{revoked: bool}`. |
| 5 | `POST` | `/user/get_users_info` | `CheckToken` | Body: `{userIDs: []string}`. Resp: `{usersInfo: [{userID, nickname, account, ...}]}` (password scrubbed). |
| 6 | `POST` | `/user/update_user_password` | `CheckToken` | Body (`<=64KiB`): `{userID (optional, defaults to token user), password (6-72B), currentPassword}`. Bumps `authEpoch`, revokes all sessions. Resp: `{}`. |
| 7 | `POST` | `/user/logout` | `CheckToken` | Body: `{userID}` (defaults to opUserID). Revokes current session (`sessionID` from JWT context). Resp: `{revoked: true}`. |
| 8 | `POST` | `/user/get_profile` | `CheckToken` | Body: `{targetUserID}` (defaults to opUserID). Resp: `{profile, relation?, orgHistory?}`. Cross-dept visibility & `orgHistory` privacy enforced. |
| 9 | `POST` | `/user/update_profile` | `CheckToken` | Body: `{nickname?, signature?, email?, phone?}`. Updates self profile & rebuilds `search_tokens`. Resp: `{profile}`. |
| 10 | `POST` | `/user/register_push_token` | `CheckToken` | Body: `{deviceID, platform (android\|ios\|ohos), provider (mipush\|fcm\|hms\|oppo\|vivo\|honor\|apns_voip\|ohos_push\|webhook), token, appID?, sandbox?}`. Resp: `{registered}`. |
| 11 | `POST` | `/user/unregister_push_token` | `CheckToken` | Body: `{deviceID, provider?}`. Resp: `{unregistered}`. |

#### `/directory` Group (3 routes, all `CheckToken`)
| # | Method | Path | Request / Response Contract |
| :--- | :--- | :--- | :--- |
| 12 | `POST` | `/directory/search` | Body: `{keyword, deptID?, scope? ("all"\|"org"\|"contacts"\|"exact"), offset?, limit?}`. ReDoS-safe prefix search on `search_tokens`. Resp: `{total, users}`. |
| 13 | `POST` | `/directory/get_org_tree` | Body: `{clientVersion?}`. Resp: `{treeVersion, notModified, memberVisibility, departments}`. |
| 14 | `POST` | `/directory/get_dept_members` | Body: `{deptID, offset?, limit?}`. Resp: `{deptID, total, members, restricted?}`. |

#### `/contact` Group (7 routes, all `CheckToken`)
| # | Method | Path | Request / Response Contract |
| :--- | :--- | :--- | :--- |
| 15 | `POST` | `/contact/sync_snapshot` | Body: `{updatedAfterMs?}`. Resp: `{serverTimeMs, contacts, groups, pendingCount}`. |
| 16 | `POST` | `/contact/upsert_relation` | Body: `{targetUserID, remark?, isFavorite?, isBlocked?, groupIDs?, hasGroupIDs?}`. Publishes `contact.relation_updated`. Resp: `{relation}`. |
| 17 | `POST` | `/contact/remove_relation` | Body: `{targetUserID}`. Resp: `{removed}`. |
| 18 | `POST` | `/contact/manage_group` | Body: `{action ("create"\|"rename"\|"reorder"\|"delete"), groupID?, name?, sortOrder?}`. Resp: `{group?, groups}`. |
| 19 | `POST` | `/contact/send_request` | Body: `{toUserID, greeting?}`. Rejects if blocked (`300001`). Resp: `{request?, autoAccepted, relation?}`. |
| 20 | `POST` | `/contact/handle_request` | Body: `{requestID, accept}`. Resp: `{request, relation?}`. |
| 21 | `POST` | `/contact/list_requests` | Body: `{limit?}`. Resp: `{requests, pendingCount}`. |

#### `/call` Group (5 routes, all `CheckToken`)
| # | Method | Path | Request / Response Contract |
| :--- | :--- | :--- | :--- |
| 22 | `POST` | `/call/start` | Body: `{calleeUserID, mode? ("direct"\|"meeting_invite"), mediaType? ("audio"\|"video"), meetingID?, e2eeRequired?, keyOffer?, keyRoomSID?}`. Resp: `{session}`. |
| 23 | `POST` | `/call/accept` | Body: `{callID, keyStep? ("status"\|"prove"\|"confirm"\|"deny"), keyMessage?, keyProof?}`. Resp: `{session, liveKit?, keyState?}`. |
| 24 | `POST` | `/call/reject` | Body: `{callID, reason? ("rejected"\|"busy"\|"timeout")}`. Resp: `{callID, state}`. |
| 25 | `POST` | `/call/cancel` | Body: `{callID, reason? ("cancelled"\|"timeout")}`. Resp: `{callID, state}`. |
| 26 | `POST` | `/call/active` | Empty body. Resp: `{session?}` (only active `ringing` incoming call for opUserID). |

#### WebSocket & LiveKit Webhook (2 routes)
| # | Method | Path | Auth | Request / Response Contract |
| :--- | :--- | :--- | :--- | :--- |
| 27 | `GET` | `/ws/events` | `CheckTokenWS` | Query: `?since_seq=<int64>`. Upgrades to WebSocket; emits `hello_ok` + real-time events (see Section 8). |
| 28 | `POST` | `/webhook/livekit` | LiveKit JWT (`Authorization`) | Verifies LiveKit webhook signature (`503` if unconfigured, `401` if invalid, `500` on processing failure, `200` on success/dedup). Ignores AI agent participants; updates `om:presence:meeting:<userID>`. |

#### Desktop Translation Bundles (2 public read-only routes)
| # | Method | Path | Auth / Limiter | Notes |
| :--- | :--- | :--- | :--- | :--- |
| D1 | `GET` | `/downloads/i18n/manifest.json` | Public + `i18nDownloadLimiter` (120/min/IP when `i18nDir` enabled) | Serves `manifest.json` from `server.public.i18nDir` (`404` when unconfigured/empty; `<= 1 MiB`, in-memory SHA-256 `ETag` cache, `Cache-Control: no-cache`, `nosniff`). |
| D2 | `GET` | `/downloads/i18n/:filename` | Public + `i18nDownloadLimiter` (120/min/IP when `i18nDir` enabled) | Serves validated `(cohavora\|qt)_<lang>.qm` catalogs using Go 1.22 safe path validation (`EvalSymlinks` + `Rel` + `Lstat` + `SameFile`; `400` invalid name, `404` missing/empty/unconfigured, `<= 4 MiB`, in-memory SHA-256 `ETag` cache, `Cache-Control: public, max-age=60, must-revalidate`, `nosniff`). |

#### `/meeting` Group (17 routes, all `CheckToken`)
| # | Method | Path | Request / Response Contract |
| :--- | :--- | :--- | :--- |
| 29 | `POST` | `/meeting/book_meeting` | Header `X-Meeting-E2EE-Required`. Body: `BookMeetingReq` + optional `inviteeUserIDs`. Resp: `{detail, e2eeRequired?}` (`detail.inviteeUserIDs` populated if invitees saved). |
| 30 | `POST` | `/meeting/create_immediate_meeting` | Header `X-Meeting-E2EE-Required`. Body: `CreateImmediateMeetingReq`. Resp: `{detail, liveKit, e2eeRequired?}`. |
| 31 | `POST` | `/meeting/join_meeting` | Body: `{meetingID, userID, password}`. Resp: `{liveKit, e2eeRequired?}`. |
| 32 | `POST` | `/meeting/get_meeting_token` | Body: `{meetingID, userID}`. Checks creator / live room member / bound participant session / invite admission. Resp: `{meetingID, liveKit, e2eeRequired?}`. |
| 33 | `POST` | `/meeting/request_agent_token` | Body: `{meetingID, userID, role ("transcriber"\|"translator"), displayName, sourceLanguage, targetLanguage, forceTakeover}`. Resp: `{meetingID, agentIdentity, liveKit, expiresAtSeconds, replacedAgentIdentity?}` or `errCode 200005` on conflict. |
| 34 | `POST` | `/meeting/get_agent_status` | Body: `{meetingID, userID}`. Resp: `{meetingID, hasOnlineAgent, agents}`. |
| 35 | `POST` | `/meeting/update_meeting` | Body: `UpdateMeetingRequest` + optional `inviteeUserIDs`. Accepts `FlexBool`/`FlexInt32`/`FlexInt64`/`FlexString` (see Section 7); preserves unknown settings keys. Resp: `{}`. |
| 36 | `POST` | `/meeting/get_meeting` | Body: `{userID, meetingID}`. Redacts `password` for non-hosts; hides unauthorized meetings as `1004`. Resp: `{meetingDetail}`. |
| 37 | `POST` | `/meeting/get_meetings` | Body: `{userID, status: []string}`. Queries live rooms for `In-Progress` host ownership + DB for invitee/booked/completed; merges `inviteeUserIDs`; redacts non-host passwords. Resp: `{meetingDetails}`. |
| 38 | `POST` | `/meeting/leave_meeting` | Body: `{meetingID, userID}`. Clears participant session, pending meeting invite, presence, and removes from LiveKit. Resp: `{}`. |
| 39 | `POST` | `/meeting/end_meeting` | Body: `{meetingID, userID, endType (0=CancelType, 1=EndType)}`. `endType` MUST be explicitly present and `0` or `1` (`nil` or `99` -> `1001 ArgsError`). Resp: `{}`. |
| 40 | `POST` | `/meeting/set_personal_setting` | Body: `{meetingID, userID, cameraOnEntry? (FlexBool), microphoneOnEntry? (FlexBool)}`. Resp: `{}`. |
| 41 | `POST` | `/meeting/get_personal_setting` | Body: `{meetingID, userID}`. Resp: `{setting: {cameraOnEntry, microphoneOnEntry}}`. |
| 42 | `POST` | `/meeting/operate_meeting_all_stream` | Body: `{meetingID, operatorUserID, cameraOnEntry? (FlexBool), microphoneOnEntry? (FlexBool)}`. Resp: `{streamNotExistUserIDList, failedUserIDList}`. |
| 43 | `POST` | `/meeting/modify_meeting_participant_name` | Body: `{meetingID, userID, participantUserID, nickname}`. Resp: `{}`. |
| 44 | `POST` | `/meeting/remove_participants` | Body: `{meetingID, userID, participantUserIDs}`. Revokes LiveKit admission + kicks participants. Resp: `{successUserIDList, failedUserIDList}`. |
| 45 | `POST` | `/meeting/set_meeting_host_info` | Body: `{meetingID, userID, hostUserID? (FlexString), coHostUserIDs}`. Sends `MeetingHostData` room notification. Resp: `{}`. |

---

### 6.2 `:11022` Admin Console & Organization HTTP Surface (19 routes)

| # | Method | Path | Auth / Limiter | Contract |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `GET` | `/` | Public | Serves embedded `index.html` (`Cache-Control: no-cache, no-store, must-revalidate`) |
| 2 | `GET` | `/admin/ui` | Public | Serves embedded `index.html` (same `Cache-Control`) |
| 3 | `GET` | `/admin/ui/*filepath` | Public | Serves embedded static assets (`app.css`, `app.js`, `locale.js`); rejects `..` with `404`; empty or `index.html` serves index; `Cache-Control: no-cache` |
| 4 | `POST` | `/admin/login` | Public + `adminAuthLimiter` (20/min/IP) | Body: `{account, password}`. Verifies `orgFounders` allowlist; writes `om:admin:token:<userID>`. Resp: `{adminAccount, adminToken, nickname}`. |
| 5 | `POST` | `/admin/user/register` | Public + `adminAuthLimiter` (20/min/IP) | Body: `{nickname, account, password (6-72B)}`. Self-service registration (8-digit `userID`). Resp: `data: null`. |
| 6 | `POST` | `/admin/logout` | `RequireFounder` | Clears `om:admin:token:<userID>`. Resp: `{ok: true}`. |
| 7 | `GET` | `/admin/me` | `RequireFounder` | Resp: `{userID, account, nickname, foundersCount}`. |
| 8 | `GET` | `/admin/org/snapshot` | `RequireFounder` | Recovers pending org journal, returns full snapshot `{orgCode, treeVersion, memberVisibility, crossDepartmentProfileDetails, orgTreeMemberCounts, departments, members, users, employeeRecords}`. |
| 9 | `POST` | `/admin/org/apply` | `RequireFounder` | Body (`<=8MiB`): full snapshot mutation with WAL journal & optional `expectedVersion` (`409` on mismatch). Returns full snapshot + `notified`, `updatedUsersCount`. |
| 10 | `GET` | `/admin/org/overview` | `RequireFounder` | Returns compact tree + aggregated counts `{treeVersion, orgCode, departments, departmentCounts, treeMemberGroups, userCount, orgUserCount, recordCount, memberVisibility, crossDepartmentProfileDetails, orgTreeMemberCounts}`. |
| 11 | `GET` | `/admin/org/memberships` | `RequireFounder` | Returns `{treeVersion, members}`. |
| 12 | `POST` | `/admin/org/users/query` | `RequireFounder` | Body (`<=4MiB`): `orgUserPageQuery`. Returns 100-row page `{rows, page, pageSize: 100, total}`. |
| 13 | `GET` | `/admin/org/employee_records` | `RequireFounder` | Query: `?userID=&status=active|removed&search=&page=`. Returns 100-row page `{rows, page, pageSize: 100, total}`. |
| 14 | `POST` | `/admin/org/commit` | `RequireFounder` | Body (`<=8MiB`): compact org delta with required `expectedVersion` (`409` on mismatch). Returns `{treeVersion, notified, updatedUsersCount, departmentIDs}`. |
| 15 | `POST` | `/admin/org/upsert_department` | `RequireFounder` | Body: `{path, sortOrder?}`. Creates department hierarchy by `/` path, bumps version, broadcasts `org.tree_updated`. Resp: `{departments, treeVersion}`. |
| 16 | `POST` | `/admin/user/import/json` | `RequireFounder` | Multipart form field `data` (JSON array of `definition.User`). Upserts users & departments, allocates employee numbers. |
| 17 | `POST` | `/admin/user/import/xlsx` | `RequireFounder` | Multipart form field `data` (`.xlsx` sheet `"Sheet1"`). Upserts users & departments. |
| 18 | `POST` | `/admin/user/set_status` | `RequireFounder` | Body: `{userID, status (0\|1), reason?}`. Updates status, bumps `authEpoch`; if `status == 1`, revokes all sessions (`account_disabled`). Resp: `{updated, kickedSessions}`. |
| 19 | `POST` | `/admin/user/force_logout` | `RequireFounder` | Body: `{userID, reason?, bumpEpoch? (default true)}`. Clears admin token and revokes all user sessions (`admin_kick`). Resp: `{kickedSessions}`. |

---

### 6.3 `:17880` LiveKit Signaling Admission Reverse Proxy (4 endpoints)
| # | Method | Path | Contract |
| :--- | :--- | :--- | :--- |
| 1 | `GET` | `/rtc` | LiveKit signaling v0 WebSocket reverse proxy to `rtc.innerURL` |
| 2 | `GET` | `/rtc/v1` | LiveKit signaling v1 WebSocket reverse proxy to `rtc.innerURL` |
| 3 | `GET`, `OPTIONS` | `/rtc/validate` | LiveKit signaling v0 pre-flight validation reverse proxy |
| 4 | `GET`, `OPTIONS` | `/rtc/v1/validate` | LiveKit signaling v1 pre-flight validation reverse proxy |

**Admission Enforcement Rules on `:17880`:**
1. Reject any path outside `/rtc`, `/rtc/v1`, `/rtc/validate`, `/rtc/v1/validate` with `404` (`"unsupported signaling version"`), or `404` (`"signaling version disabled"`) if disabled in `rtc.signalVersions`.
2. `OPTIONS` on `/validate` routes returns `204` with CORS headers. All other methods except `GET` return `405`.
3. Reject query parameter `publish` with `400`.
4. Extract token from `Authorization: Bearer <jwt>` (if header present, must start with `"Bearer "`), else query `?access_token=`.
5. Validate HS256 JWT with `rtc.apiSecret`: require `iss == rtc.apiKey`, `exp != nil`, `sub != ""`, `video.roomJoin == true`, `video.room != ""`, and `attributes["cohavora.admission"] != ""` -> else `401`.
6. Acquire distributed Redis lock `om:lk:admission:<sha256(len(room)+":"+room+sub)>:lock`; compare stored generation against `attributes["cohavora.admission"]`. Missing, `"blocked:*"` prefix, or mismatch -> `403` (`"signaling ticket revoked"`).
7. If `video.canUpdateOwnMetadata == true` AND (`v1` path or query `join_request` present): return `404` when `v1 && v0_enabled` (forcing client fallback to `v0`), else `403`.
8. Strip `access_token` and `attributes` from upstream query string, set `Authorization: Bearer <jwt>`, release admission lock on upstream response headers (`ModifyResponse`), and proxy to `rtc.innerURL` (`502` on upstream failure).

---

### 6.4 `:21100` Prometheus Metrics Endpoint (1 endpoint)
| # | Method | Path | Contract |
| :--- | :--- | :--- | :--- |
| 1 | `GET` | `/metrics` | Unified Prometheus text exposition endpoint combining HTTP request metrics (`app_requests_total`, `app_request_duration_seconds`, `app_request_size_bytes`, `app_response_size_bytes`, `app_custom_total`), business counters (`meeting_created_counter`, `user_register_total`), and Go runtime collectors. |

---

## 7. Optional Field Presence Rules (`FlexBool`, `FlexInt32`, `FlexInt64`, `FlexString` & Explicit `optional`)

Endpoints accepting partial updates or tri-state controls (`UpdateMeetingRequest`, `SetPersonalMeetingSettingsReq`, `OperateRoomAllStreamReq`, `SetMeetingHostInfoReq`, `EndMeetingReq`, `BookMeetingReq`, `CreateImmediateMeetingReq`) MUST distinguish **omitted / `null`** from **explicit zero/false**:

| Wire Form | `FlexBool` Result | `FlexInt32` / `FlexInt64` Result | `FlexString` Result |
| :--- | :--- | :--- | :--- |
| Key absent or `null` | `nil` (unchanged / omit) | `nil` (unchanged / omit) | `nil` (unchanged / omit) |
| Bare JSON primitive (`false`, `0`, `60`, `"abc"`) | `&FlexBool{Value: false}` | `&FlexInt32{Value: 0}` / `60` | `&FlexString{Value: "abc"}` |
| Quoted integer string (`"60"` inside `{"value":"60"}`) | `—` | `&FlexInt32{Value: 60}` | `—` |
| Wrapper object (`{"value": false}`, `{"value": 0}`, `{"value": "60"}`, `{"value": "abc"}`) | `&FlexBool{Value: false}` | `&FlexInt32{Value: 0}` / `60` | `&FlexString{Value: "abc"}` |
| Empty wrapper object (`{}`) | `&FlexBool{Value: false}` (proto3 default inside present submessage) | `&FlexInt32{Value: 0}` | `&FlexString{Value: ""}` |

- **`EndMeetingReq.endType`** (`*int32` / `optional MeetingEndType`):
  - Absent or `null` -> `nil` -> **MUST reject with `1001 ArgsError`** (never default to `0` / `CancelType`).
  - `0` -> `CancelType` (deletes meeting record); `1` -> `EndType` (marks `Completed` or next `Scheduled` repeat). Any other integer -> reject with `1001 ArgsError`.
- **`e2eeRequired`** (`*bool`):
  - `nil` -> omitted in JSON responses (unknown policy).
  - `false` -> serialized as `"e2eeRequired": false`.
  - `true` -> serialized as `"e2eeRequired": true`.

---

## 8. WebSocket Event Gateway Protocol (`/ws/events`)

### 8.1 Connection Lifecycle & Limits
- Query: `GET /ws/events?since_seq=<int64>`
- `maxInboundMsgBytes`: `64 KiB` (`65536`)
- `pongWait`: `55s`; `writeWait`: `10s`; outbound `sendCh`: buffer `128` (slow consumers are closed cleanly so client reconnects via `since_seq`)
- `presenceBatchTick`: `200ms` coalesce flush interval
- `maxFixedWatch`: `500`; `maxViewportWatch`: `200`
- On connect:
  - Supersedes older socket with same `sessionID` via WebSocket close `1000` (`"superseded"`).
  - Supersedes older socket in the same single-active platform group (`desktop` or `mobile`) with a different `sessionID` via `session.kicked` + close code `4001` (`duplicated_login`).
  - Sends `hello_ok` envelope containing `serverTimeMs`, `latestSeq`, `syncResetRequired`, `missedEvents`, `activeIncomingCall`, `selfPresence`, and `activeSessions`.

### 8.2 Inbound Client JSON Frames
- `{"type": "ping", "manualStatus": "online"|"away"}`:
  - Refreshes `om:presence:conns:<userID>` TTL (`45s`) and backfills legacy `om:presence:meeting:<userID>` keys into `om:presence:in_meeting_index` via `HSETNX`; it does **not** renew `om:presence:meeting:<userID>` TTL (long meetings are renewed and stale overrides are cleared by `PatrolOnce` against LiveKit).
  - Every 3rd ping (`pingCount % 3 == 0`), validates session state against Redis/DB; if revoked/disabled/epoch-changed/expired, sends `session.kicked` and closes with `4001`.
  - Replies with `{"type": "pong", "timestampMs": ..., "payload": {"serverTimeMs": ..., "selfPresence": ...}}`.
- `{"type": "presence.watch", "fixedUserIDs": [...], "userIDs": [...]}`:
  - Replaces `fixedWatch` (if non-nil, max 500) and `viewportWatch` (if non-nil, max 200); fetches initial `GetPresenceBatch` and queues for next `presence.changed_batch`.

### 8.3 Outbound Server Envelopes
Base `Envelope`: `{"type": string, "seq"?: int64, "timestampMs": int64, "payload"?: object}`

- **Durable Inbox Events** (assigned monotonic `seq` via `om:evt:seq:<userID>`, retained up to 500 items for 7 days in `om:evt:inbox:<userID>`):
  - `contact.relation_updated`
  - `contact.request_received`
  - `contact.request_handled`
  - `meeting.invited` (`{meetingID, title, creatorUserID, scheduledTime}`)
- **Ephemeral Events** (not stored in durable inbox):
  - `hello_ok`, `pong`, `presence.changed_batch` (`{items: [PresenceRecord]}`)
  - `org.tree_updated` (`{treeVersion}`)
  - `session.kicked`: Versioned envelope (`major: 1, minor: 0, capabilities: [...], requiredCapabilities: [...]`). Gateway validates duplicate keys & audience restrictions before fan-out; strips routing IDs (`KickNotice`) when delivering to target socket and closes with code `4001` (`reason`).
  - `session.devices_changed`: Versioned or legacy envelope (`{activeSessions, trigger, changedPlatform, changedDeviceName?}`).
  - `call.incoming`, `call.accepted`, `call.rejected`, `call.cancelled`, `call.timeout`, `call.handled_elsewhere`.
