# Cohavora Server

[English](README.md) · **简体中文**

Cohavora Server 是参考 OpenMeeting 业务逻辑以 [Go](go.mod) 独立实现的服务端，支持 Windows、Linux、Android 和 HarmonyOS 客户端。一个可执行文件提供登录、联系人、通话、会议控制、实时事件和管理控制台，音视频由 LiveKit 传输。

[快速开始](#快速开始) · [源码运行](#源码运行) · [配置](#配置) · [接口](#接口) · [运维](#运维) · [开发](#开发)

## 快速开始

使用 [Docker Compose](deployments/docker-compose.yml) 可以在本机启动完整环境。安装 Docker 和 Compose 插件后，在仓库根目录执行以下命令。

> [!WARNING]
> 请在隔离的开发环境中使用示例配置。它会将数据库、管理和指标端口映射到宿主机网络接口，使用预设的开发凭据，并开启公开注册。在共享网络中启动前，请先限制端口的访问范围。

```bash
docker compose -f deployments/docker-compose.yml up -d --build
docker compose -f deployments/docker-compose.yml ps
```

Compose 会启动 MongoDB 6.0.2、Redis 7.0.0、LiveKit（默认按镜像摘要锁定为 `v1.14.1`，也可通过 `COHAVORA_LIVEKIT_IMAGE` 设为 `livekit/livekit-server:latest` 或其他指定版本）和 Cohavora Server。等待服务端进入健康状态后，检查公开 API。

```bash
curl -fsS http://127.0.0.1:11102/healthz
curl -fsS http://127.0.0.1:11102/readyz
```

两个接口都应返回 HTTP 200 和 `{"status":"ok"}`。就绪检查会访问 MongoDB 和 Redis，并检查应用处理器是否已初始化。要验证音视频，请再使用两个客户端加入同一场会议。

### 首次登录管理控制台

打开[管理控制台](http://127.0.0.1:11022/admin/ui)。默认的组织创始人名单为空，需将已有账号加入名单才能登录。

1. 在全新的隔离环境中，向 `11022` 端口的 `POST /admin/user/register` 提交包含 `account`、`nickname` 和 `password` 的 JSON 对象来创建用户。已有账号可跳过这一步。

   ```bash
   curl -fsS http://127.0.0.1:11022/admin/user/register \
     -H 'Content-Type: application/json' \
     -d '{"account":"your-account","nickname":"Admin","password":"<your-strong-password>"}'
   ```
2. 将该账号或用户 ID 加入 `OPENMEETING_ORG_FOUNDERS`，完成账号初始化后关闭公开注册。
3. 重新创建服务端容器，再用这个账号登录。以下 Bash 示例中的 `your-account` 需替换为实际账号。

```bash
export OPENMEETING_ORG_FOUNDERS='your-account'
export COHAVORA_ALLOW_PUBLIC_REGISTER=false
docker compose -f deployments/docker-compose.yml up -d cohavora-server
```

后续执行 Compose 时也要保留这两个环境变量。运行 `docker compose -f deployments/docker-compose.yml down` 可以停止服务并保留命名数据卷。

### 生产环境部署

预发布或生产环境请使用拆分后的生产编排 [docker-compose.prod.yml](deployments/docker-compose.prod.yml)，并配合 [server.prod.example.yml](config/server.prod.example.yml) 与 [.env.prod.example](deployments/.env.prod.example)：

- 启用 `COHAVORA_ENV=production`（`server.environment: "production"`），启动阶段强制校验公开与管理 JWT 密钥互相独立、拒绝内置开发默认密钥、要求 LiveKit API Secret 至少 32 字节，并要求 MongoDB 与 Redis 均启用认证。
- MongoDB 以带鉴权的单节点副本集运行（`--auth --replSet rs0 --keyFile`，首次启动自动完成副本集初始化以满足组织多文档事务要求；`COHAVORA_MONGO_URI` 需包含 `replicaSet=rs0`），Redis 启用 `--requirepass`，两者仅挂载在 `internal: true` 内部网络，**不向宿主机暴露端口**。
- 容器内部仍监听 `0.0.0.0` 以保证 Docker 网桥间通信与健康检查正常；宿主机侧将管理端口（`11022`）与指标端口（`21100`）严格绑定到 `127.0.0.1`，且默认关闭公开注册（`COHAVORA_ALLOW_PUBLIC_REGISTER=false`）。
- LiveKit 原始信令端口 `7880` 不暴露到宿主机，客户端统一经过受保护的信令准入代理（`17880`）；媒体传输采用单端口 UDP Mux 多路复用（`COHAVORA_LIVEKIT_UDP_PORT`，默认 `7882/udp`）与 TCP ICE 回退端口（`COHAVORA_LIVEKIT_TCP_PORT`，默认 `7881/tcp`），宿主机与容器 `1:1` 同端口映射以保持 ICE 候选端口一致。

```bash
cp deployments/.env.prod.example deployments/.env.prod
# 按模板填写 deployments/.env.prod 中的全部必填生产凭据
docker compose --env-file deployments/.env.prod -f deployments/docker-compose.prod.yml up -d --build
```

## 源码运行

已有 MongoDB、Redis 和 LiveKit 时，可以直接运行 Go 服务端。组织多文档事务要求 MongoDB 运行在副本集模式：本地单机 `mongod` 须附带 `--replSet rs0` 启动并执行一次 `mongosh --eval 'rs.initiate()'` 初始化单节点副本集，同时在 `mongo.uri` 中附带 `replicaSet=rs0`。需要 [Go 1.22.7 或更高版本](go.mod)。以下命令使用 Bash。如果已经启动完整的 Compose 环境，请先停止它，或为本地进程配置不同的监听端口。

1. 如果还没有本地配置，将[配置模板](config/server.example.yml) 复制到 `config/server.yml`。Git 已忽略这个路径。

   ```bash
   cp -n config/server.example.yml config/server.yml
   ```

2. 分别设置公开 API 和管理 API 的签名密钥，每个至少 32 字节。填入与 LiveKit 实例一致的 API Key 和 Secret，并按[配置说明](#配置)核对数据库地址和凭据。
3. 配置 LiveKit，将带签名的 Webhook 发往公开端口的 `POST /webhook/livekit`。请使用 **LiveKit 所在环境能访问的地址**。两个进程位于同一台主机时，可以使用 `http://127.0.0.1:11102/webhook/livekit`。
4. 编译并启动服务端，再开一个终端执行[健康检查](#快速开始)。

   ```bash
   go build -trimpath -o out/cohavora-server ./cmd/cohavora-server
   ./out/cohavora-server -version
   ./out/cohavora-server -config config/server.yml -mode all
   ```

也可以使用 `make build` 生成相同的可执行文件。需要写入版本号时，在 `go build` 的包路径前添加 `-ldflags "-s -w -X main.Version=0.1.0"`。发送 `SIGINT` 或 `SIGTERM` 可以让服务优雅退出。

## 架构

服务端采用模块化单体架构。MongoDB 保存用户、组织和会议记录。Redis 支持会话、在线状态、事件分发、限流和分布式锁。信令代理会先检查入会权限和吊销状态，再将连接转发给 LiveKit。

| 监听服务 | 默认端口 | 生效模式 | 入口 |
| --- | --- | --- | --- |
| 公开 HTTP 和 WebSocket | `11102` | `all`、`public` | `/user/*`、`/directory/*`、`/contact/*`、`/call/*`、`/meeting/*`、`/ws/events`、`/webhook/livekit`、`/healthz`、`/readyz` |
| 管理 HTTP | `11022` | `all`、`admin` | `/`、`/admin/ui`、`/admin/*` |
| LiveKit 信令 | `17880` | `all`、`public` | `/rtc`、`/rtc/v1` 及各自的 `/validate` 路径 |
| Prometheus | `21100` | 启用后适用于所有模式 | `/metrics` |

默认模式为 `all`。在同一台主机上分进程运行 `public` 和 `admin` 时，请分别设置指标端口，或在其中一个进程中关闭指标服务。在容器编排中以 `admin` 模式单独运行镜像时，请将容器健康检查覆盖为探测 `http://127.0.0.1:11022/healthz`（镜像默认探测 `11102` 端口）。

```mermaid
flowchart LR
    C["Cohavora 客户端"] -->|"HTTP / WS · 11102"| S["Cohavora Server"]
    C -->|"RTC 信令 · 17880"| S
    A["管理控制台"] -->|"HTTP · 11022"| S
    S -->|"API / 信令"| L["LiveKit"]
    L -->|"Webhook 回调"| S
    C <-->|"音视频"| L
    S --> M[("MongoDB")]
    S --> R[("Redis")]
```

## 配置

[配置加载器](internal/config/config.go)先读取 YAML，再应用非空环境变量，最后补齐默认值。[示例 YAML](config/server.example.yml) 中的凭据留空。[容器镜像](deployments/Dockerfile)将它放在 `/app/config/server.yml`。即使挂载了自定义 YAML，Compose 传入的环境变量仍会生效。

| 环境变量 | YAML 字段 | 用途 |
| --- | --- | --- |
| `COHAVORA_ENV` | `server.environment` | 设为 `production` 时启用生产级密钥与数据库认证启动校验 |
| `COHAVORA_PUBLIC_TOKEN_SECRET` | `auth.publicToken.secret` | 公开 API 的 JWT 签名密钥 |
| `COHAVORA_ADMIN_TOKEN_SECRET` | `auth.adminToken.secret` | 管理 API 的 JWT 签名密钥 |
| `COHAVORA_MONGO_URI` | `mongo.uri` | MongoDB 连接串。模板中的 `mongo.database` 为 `openmeeting_v1` |
| `COHAVORA_MONGO_USERNAME` | `mongo.username` | 可选，覆盖 MongoDB 用户名 |
| `COHAVORA_MONGO_PASSWORD` | `mongo.password` | 可选，覆盖 MongoDB 密码 |
| `COHAVORA_REDIS_ADDR` | `redis.address` | 多个 `host:port` 地址用逗号分隔 |
| `COHAVORA_REDIS_PASSWORD` | `redis.password` | Redis 密码 |
| `COHAVORA_LIVEKIT_URL` | `livekit.url` | 返回给客户端的信令地址，多个地址用逗号分隔 |
| `COHAVORA_LIVEKIT_INNER_URL` | `livekit.innerURL` | 服务端访问 LiveKit 的内部 HTTP 地址 |
| `COHAVORA_LIVEKIT_API_KEY` | `livekit.apiKey` | LiveKit API 和 Webhook 使用的 Key |
| `COHAVORA_LIVEKIT_API_SECRET` | `livekit.apiSecret` | 对应的 LiveKit Secret |
| `COHAVORA_ALLOW_PUBLIC_REGISTER` | `server.admin.allowPublicRegister` | 是否允许未登录用户注册，默认为 `true` |
| `OPENMEETING_ORG_FOUNDERS` | `server.admin.orgFounders` | 向 YAML 中的创始人名单追加账号或用户 ID，多个值用逗号分隔 |
| `COHAVORA_LIVEKIT_IMAGE` | *仅 Compose* | [Compose](deployments/docker-compose.yml) 使用的 LiveKit 容器镜像（默认按摘要锁定 `v1.14.1`，可设为 `livekit/livekit-server:latest` 或其他指定版本） |

### 网络地址

| 目标 | 从宿主机访问 | 从服务端容器访问 |
| --- | --- | --- |
| MongoDB | `localhost:37017` | `mongo:27017` |
| Redis | `localhost:16379` | `redis:6379` |
| LiveKit 控制接口 | `http://127.0.0.1:17883` | `http://livekit:7880` |

手机或其他远程客户端接入时，将默认的 `ws://127.0.0.1:17880` 改为设备可访问的信令地址。LiveKit 内部 HTTP 端口只应对内开放。Compose 为媒体传输单独映射了 `17881/tcp` 和 `17882/udp`。

服务端进程仅监听明文 HTTP 和 WebSocket；生产环境请通过反向代理提供 TLS（`https://` 与 `wss://`），并在 YAML 中配置 `server.public.trustedProxies` 和 `server.admin.trustedProxies`，使基于 IP 的限流识别真实客户端地址而非代理地址。移动端来电推送唤醒（`push.fcm`、`push.mipush` 和 `push.webhook`）同样通过 [YAML 配置](config/server.example.yml) 启用，不设环境变量覆盖。

## 接口

公开业务接口使用 `POST` 提交 JSON，需要携带非空的 `operationID` 请求头。访问受保护的接口时，在 `token` 请求头中传入访问令牌。即使 HTTP 状态码为 200，也要检查响应中的 `errCode`。业务成功时该值为 `0`。

没有账号时，可以发送一条不带令牌的请求，检查鉴权是否生效。

```bash
curl -sS http://127.0.0.1:11102/meeting/get_meetings \
  -H 'Content-Type: application/json' \
  -H 'operationID: readme-auth-check' \
  -d '{}'
```

缺少令牌时预期返回 `errCode: 1502`。实际调用时，为每次操作分配独立的操作 ID。客户端通过需要鉴权的 `GET /ws/events` WebSocket 接收事件。LiveKit 将签名事件发送到 `POST /webhook/livekit`。

<details>
<summary>公开 API 路由列表</summary>

用斜杠连接前缀和操作名，例如 `POST /meeting/join_meeting`。鉴权和限流配置见[公开路由](internal/transport/publichttp/router.go)。

| 前缀 | POST 操作 |
| --- | --- |
| `/user` | `login`, `refresh_token`, `sessions`, `revoke_session`, `get_users_info`, `update_user_password`, `logout`, `get_profile`, `update_profile`, `register_push_token`, `unregister_push_token` |
| `/directory` | `search`, `get_org_tree`, `get_dept_members` |
| `/contact` | `sync_snapshot`, `upsert_relation`, `remove_relation`, `manage_group`, `send_request`, `handle_request`, `list_requests` |
| `/call` | `start`, `accept`, `reject`, `cancel`, `active` |
| `/meeting` | `book_meeting`, `create_immediate_meeting`, `join_meeting`, `get_meeting_token`, `request_agent_token`, `get_agent_status`, `update_meeting`, `get_meeting`, `get_meetings`, `leave_meeting`, `end_meeting`, `set_personal_setting`, `get_personal_setting`, `operate_meeting_all_stream`, `modify_meeting_participant_name`, `remove_participants`, `set_meeting_host_info` |

</details>

<details>
<summary>管理 API 路由与权限</summary>

[管理路由](internal/transport/adminhttp/router.go)通过 `/` 和 `/admin/ui` 提供控制台。`POST /admin/login` 和 `POST /admin/user/register` 均有限流。下列接口要求组织创始人会话，使用 `Authorization: Bearer <adminToken>` 或 `token` 请求头传入登录返回的 `adminToken`。

| 方法 | 创始人专用接口 |
| --- | --- |
| `GET` | `/admin/me`, `/admin/org/snapshot`, `/admin/org/overview`, `/admin/org/memberships`, `/admin/org/employee_records` |
| `POST` | `/admin/logout`, `/admin/org/apply`, `/admin/org/users/query`, `/admin/org/commit`, `/admin/org/upsert_department`, `/admin/user/import/json`, `/admin/user/import/xlsx`, `/admin/user/set_status`, `/admin/user/force_logout` |

</details>

### 接口约定

- [HTTP 和 WebSocket 接口](docs/specs/http_ws_contract.md)
- [消息格式与配置](docs/specs/wire_and_config_contract.md)
- [存储结构](docs/specs/storage_contract.md)

## 运维

| 现象 | 排查方法 |
| --- | --- |
| 启动后立即退出 | 检查 YAML 路径、必填的签名密钥和端口冲突。通过 `docker compose -f deployments/docker-compose.yml logs --tail=100 cohavora-server` 查看容器日志。 |
| `/healthz` 正常，`/readyz` 返回 503 | 检查 MongoDB、Redis 的连通性、凭据和依赖服务日志。管理端口仅提供 `/healthz` 探针。 |
| 无法登录管理控制台 | 确认账号已创建且未禁用，并已将账号或用户 ID 加入创始人名单。 |
| 可以登录但无法入会 | 核对客户端信令地址、代理连通性、LiveKit 凭据和 Webhook 回调地址。已连接但没有音视频时，检查 RTC 端口。 |

默认可从 `http://127.0.0.1:21100/metrics` 采集 Prometheus 指标。通过 `log` 配置日志格式、输出位置和轮转策略。Compose 将服务端日志保存在挂载到 `/app/logs` 的数据卷中。

### 会话与会议状态

- 轮换签名密钥时可通过 `previousSecrets` 保留旧密钥。当前和历史密钥去除首尾空白后均须至少 32 字节。公开 API 的会话支持刷新令牌轮换、宽限期和分平台会话数限制。
- 服务端通过 Redis 锁串行处理组织写入和房间元数据更新。会议服务会在关房前复查房间状态，并在元数据更新失败后回读 LiveKit。日志中出现 `sync_uncertain` 时，请比对数据库中的会议记录与在线房间的实际状态。
- 参会状态采用 Redis 三态缓存：活跃房间记录、允许跳过 LiveKit 查询直接放行的短时确认空闲标记（TTL 5 分钟）以及未知/缺失状态。当 Redis 键缺失或数据丢失时，通话与状态检查会主动查询 LiveKit 在线房间并回填自愈缓存。

### 维护工具

[配置迁移脚本](scripts/migrate_legacy_config.py)需要 Python 3 和 PyYAML。脚本会覆盖目标文件，请选择尚未使用的输出路径。没有旧环境变量文件时可省略 `--env-file`。生成的配置可能含有凭据，请妥善保管。

```bash
python scripts/migrate_legacy_config.py \
  --input /path/to/legacy/config \
  --output /path/to/private/server.yml \
  --env-file /path/to/legacy/.env
```

[用户搜索清理工具](cmd/cleanup-user-search)默认只预览过期的用户 ID 搜索词条。确认目标库和预览结果后，再按需添加 `-apply` 执行清理。也可使用 `-database openmeeting_v1` 并设置 `COHAVORA_MONGO_URI`，未设置时工具会读取 `OPENMEETING_MONGO_URI`。这两个变量的优先级均高于配置文件中的连接串。

```bash
go run ./cmd/cleanup-user-search -config config/server.yml
```

## 开发

### 仓库结构

| 路径 | 职责 |
| --- | --- |
| [cmd/cohavora-server](cmd/cohavora-server) | 命令行入口、服务组装和进程生命周期 |
| [internal/transport](internal/transport) | HTTP 路由、中间件、WebSocket 网关和监听服务 |
| [internal/service](internal/service) | 鉴权、用户、组织、联系人、通话、会议、智能体和管理服务 |
| [internal/dto](internal/dto) · [internal/events](internal/events) | 请求与响应类型、房间元数据、事件和在线状态 |
| [internal/repo](internal/repo) · [internal/infra](internal/infra) | MongoDB、Redis、LiveKit 准入和推送服务 |
| [internal/pkg](internal/pkg) | JWT、密码、错误处理、日志和指标 |
| [proto/wire](proto/wire) · [internal/wire](internal/wire) | 会议通知协议和生成的 Go 代码 |
| [tests/contract](tests/contract) | HTTP、WebSocket 和 Protobuf 兼容性检查 |

### 验证

项目要求以 Apache-2.0 独立实现服务端，不引入上游传染性许可证代码或依赖其即时通信 SDK。[独立实现检查脚本](scripts/check_cleanroom.py)扫描源码头部声明、代码来源标记和依赖许可证。请先下载 Go 模块。使用自定义模块缓存时，可运行 `python scripts/check_cleanroom.py --gomodcache /path/to/go/pkg/mod`。

```bash
go mod download
make cleanroom-check
make vet
make test
python -m unittest discover -s scripts -p "test_*.py"
```

Python 测试需要 PyYAML。修改 [meeting_notify.proto](proto/wire/meeting_notify.proto) 后，请安装 `protoc` 和 `protoc-gen-go`，再运行 `make proto`。各目标对应的 Go 命令见 [Makefile](Makefile)。

## 许可证

[Apache License 2.0](LICENSE)
