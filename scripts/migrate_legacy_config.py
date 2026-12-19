# SPDX-License-Identifier: Apache-2.0
"""Convert legacy multi-file YAML configurations into unified cohavora-server YAML."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any

import yaml


LEGACY_FILES = (
    "openmeeting-api.yml",
    "openmeeting-admin-api.yml",
    "openmeeting-rpc-user.yml",
    "openmeeting-rpc-meeting.yml",
    "livekit.yml",
    "mongodb.yml",
    "redis.yml",
    "log.yml",
)

IGNORED_FILES = frozenset({"discovery.yml", "share.yml"})


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError(f"expected mapping in {path}, got {type(raw).__name__}")
    return raw


def _read_env_file(path: Path | None) -> dict[str, str]:
    if path is None or not path.is_file():
        return {}
    env: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export "):
            stripped = stripped[len("export "):].strip()
        if "=" not in stripped:
            continue
        key, val = stripped.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and ((val[0] == val[-1] == '"') or (val[0] == val[-1] == "'")):
            val = val[1:-1]
        if key:
            env[key] = val
    return env


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_str_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    out: list[str] = []
    for item in value:
        s = str(item).strip()
        if s:
            out.append(s)
    return out


def _first_port(ports: Any, default: int) -> int:
    if isinstance(ports, list) and ports:
        try:
            val = int(ports[0])
            if val > 0:
                return val
        except (TypeError, ValueError):
            pass
    return default


def _first_non_empty(*values: Any, default: str = "") -> str:
    for val in values:
        if val is None:
            continue
        s = str(val).strip()
        if s:
            return s
    return default


def _first_pos_int(*values: Any, default: int) -> int:
    for val in values:
        if val is None:
            continue
        try:
            num = int(val)
            if num > 0:
                return num
        except (TypeError, ValueError):
            continue
    return default


def _dedupe_str_list(*lists: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for lst in lists:
        for item in lst:
            s = str(item).strip()
            if s and s not in seen:
                seen.add(s)
                out.append(s)
    return out


def _build_token_section(
    primary: dict[str, Any],
    fallback_top_secret: Any = "",
    fallback_top_expire: Any = 0,
    secondary: dict[str, Any] | None = None,
    secret_override: str = "",
) -> dict[str, Any]:
    sec = secondary or {}
    p_tok = _as_dict(primary.get("token"))
    s_tok = _as_dict(sec.get("token"))

    secret = _first_non_empty(
        secret_override,
        p_tok.get("secret"),
        fallback_top_secret,
        s_tok.get("secret"),
        default="",
    )
    prev = _dedupe_str_list(
        _as_str_list(p_tok.get("previousSecrets")),
        _as_str_list(s_tok.get("previousSecrets")),
    )
    expire = _first_pos_int(
        p_tok.get("expire"),
        fallback_top_expire,
        s_tok.get("expire"),
        default=1,
    )
    access_exp = _first_pos_int(p_tok.get("accessExpireSeconds"), s_tok.get("accessExpireSeconds"), default=7200)
    refresh_days = _first_pos_int(p_tok.get("refreshExpireDays"), s_tok.get("refreshExpireDays"), default=30)
    max_life_days = _first_pos_int(
        p_tok.get("maxSessionLifetimeDays"),
        s_tok.get("maxSessionLifetimeDays"),
        default=180,
    )
    refresh_grace = _first_pos_int(p_tok.get("refreshGraceSeconds"), s_tok.get("refreshGraceSeconds"), default=60)
    access_grace = _first_pos_int(
        p_tok.get("accessVersionGraceSeconds"),
        s_tok.get("accessVersionGraceSeconds"),
        default=30,
    )

    raw_sessions = _as_dict(p_tok.get("maxActiveSessions")) or _as_dict(s_tok.get("maxActiveSessions"))
    if raw_sessions:
        max_sessions = {str(k): int(v) for k, v in raw_sessions.items()}
    else:
        max_sessions = {"desktop": 1, "mobile": 1, "web": 2}

    return {
        "secret": secret,
        "previousSecrets": prev,
        "expire": expire,
        "accessExpireSeconds": access_exp,
        "refreshExpireDays": refresh_days,
        "maxSessionLifetimeDays": max_life_days,
        "refreshGraceSeconds": refresh_grace,
        "accessVersionGraceSeconds": access_grace,
        "maxActiveSessions": max_sessions,
    }


def _build_push_section(raw_push: dict[str, Any]) -> dict[str, Any]:
    mipush = _as_dict(raw_push.get("mipush"))
    fcm = _as_dict(raw_push.get("fcm"))
    webhook = _as_dict(raw_push.get("webhook"))
    return {
        "enable": bool(raw_push.get("enable", False)),
        "timeoutSec": _first_pos_int(raw_push.get("timeoutSec"), default=5),
        "mipush": {
            "enable": bool(mipush.get("enable", False)),
            "appSecret": str(mipush.get("appSecret", "")),
            "packageName": str(mipush.get("packageName", "")),
            "endpoint": _first_non_empty(
                mipush.get("endpoint"),
                default="https://api.xmpush.xiaomi.com/v3/message/regid",
            ),
            "channelID": _first_non_empty(mipush.get("channelID"), default="cohavora_incoming_calls"),
        },
        "fcm": {
            "enable": bool(fcm.get("enable", False)),
            "projectID": str(fcm.get("projectID", "")),
            "serviceAccountFile": str(fcm.get("serviceAccountFile", "")),
            "serviceAccountJSON": str(fcm.get("serviceAccountJSON", "")),
            "tokenURI": _first_non_empty(fcm.get("tokenURI"), default="https://oauth2.googleapis.com/token"),
            "endpointBase": _first_non_empty(fcm.get("endpointBase"), default="https://fcm.googleapis.com"),
        },
        "webhook": {
            "enable": bool(webhook.get("enable", False)),
            "url": str(webhook.get("url", "")),
            "secret": str(webhook.get("secret", "")),
        },
        "hms": {"enable": bool(_as_dict(raw_push.get("hms")).get("enable", False))},
        "oppo": {"enable": bool(_as_dict(raw_push.get("oppo")).get("enable", False))},
        "vivo": {"enable": bool(_as_dict(raw_push.get("vivo")).get("enable", False))},
        "honor": {"enable": bool(_as_dict(raw_push.get("honor")).get("enable", False))},
        "apnsVoip": {"enable": bool(_as_dict(raw_push.get("apnsVoip")).get("enable", False))},
        "ohosPush": {"enable": bool(_as_dict(raw_push.get("ohosPush")).get("enable", False))},
    }


def migrate_legacy_config(config_dir: Path, env_file: Path | None = None) -> dict[str, Any]:
    """Read legacy multi-file YAML directory + optional .env and return unified server config dict."""
    if not config_dir.is_dir():
        raise FileNotFoundError(f"legacy config directory does not exist: {config_dir}")

    docs = {name: _read_yaml(config_dir / name) for name in LEGACY_FILES}

    resolved_env_path = env_file
    if resolved_env_path is None:
        candidate_in_dir = config_dir / ".env"
        candidate_parent = config_dir.parent / ".env"
        if candidate_in_dir.is_file():
            resolved_env_path = candidate_in_dir
        elif candidate_parent.is_file():
            resolved_env_path = candidate_parent
    env = _read_env_file(resolved_env_path)

    api_cfg = docs["openmeeting-api.yml"]
    admin_cfg = docs["openmeeting-admin-api.yml"]
    rpc_user_cfg = docs["openmeeting-rpc-user.yml"]
    rpc_meeting_cfg = docs["openmeeting-rpc-meeting.yml"]
    livekit_cfg = docs["livekit.yml"]
    mongo_cfg = docs["mongodb.yml"]
    redis_cfg = docs["redis.yml"]
    log_cfg = docs["log.yml"]

    api_listener = _as_dict(api_cfg.get("api"))
    admin_listener = _as_dict(admin_cfg.get("api"))
    rpc_user_prom = _as_dict(rpc_user_cfg.get("prometheus"))
    api_prom = _as_dict(api_cfg.get("prometheus"))

    env_founders = [x.strip() for x in env.get("OPENMEETING_ORG_FOUNDERS", "").split(",") if x.strip()]
    org_founders = _dedupe_str_list(_as_str_list(admin_cfg.get("orgFounders")), env_founders)

    metrics_enable = rpc_user_prom.get("enable", api_prom.get("enable", True))
    metrics_port = _first_port(rpc_user_prom.get("ports"), default=21100)

    mongo_addr = _as_str_list(mongo_cfg.get("address"))
    mongo_uri = _first_non_empty(env.get("COHAVORA_MONGO_URI"), mongo_cfg.get("uri"), default="")
    if not mongo_addr and not mongo_uri:
        mongo_addr = ["localhost:37017"]

    redis_addr = _as_str_list(redis_cfg.get("address")) or ["localhost:16379"]
    lk_urls = _as_str_list(livekit_cfg.get("url")) or ["ws://127.0.0.1:17880"]
    lk_versions = _as_str_list(livekit_cfg.get("signalVersions")) or ["v0", "v1"]

    return {
        "server": {
            "public": {
                "listenIP": _first_non_empty(api_listener.get("listenIP"), default="0.0.0.0"),
                "port": _first_port(api_listener.get("ports"), default=11102),
                "trustedProxies": _as_str_list(api_cfg.get("trustedProxies")),
            },
            "admin": {
                "listenIP": _first_non_empty(admin_listener.get("listenIP"), default="0.0.0.0"),
                "port": _first_port(admin_listener.get("ports"), default=11022),
                "trustedProxies": _as_str_list(admin_cfg.get("trustedProxies")),
                "orgFounders": org_founders,
            },
            "metrics": {
                "enable": bool(metrics_enable),
                "listenIP": "0.0.0.0",
                "port": metrics_port,
            },
        },
        "auth": {
            "publicToken": _build_token_section(
                primary=api_cfg,
                fallback_top_secret=api_cfg.get("secret", ""),
                fallback_top_expire=api_cfg.get("expire", 1),
                secondary=rpc_user_cfg,
                secret_override=env.get("COHAVORA_PUBLIC_TOKEN_SECRET", ""),
            ),
            "adminToken": _build_token_section(
                primary=admin_cfg,
                fallback_top_secret=admin_cfg.get("secret", ""),
                fallback_top_expire=admin_cfg.get("expire", 1),
                secondary=None,
                secret_override=env.get("COHAVORA_ADMIN_TOKEN_SECRET", ""),
            ),
        },
        "mongo": {
            "uri": mongo_uri,
            "address": mongo_addr,
            "database": _first_non_empty(mongo_cfg.get("database"), default="openmeeting_v1"),
            "username": str(mongo_cfg.get("username", "")),
            "password": str(mongo_cfg.get("password", "")),
            "maxPoolSize": _first_pos_int(mongo_cfg.get("maxPoolSize"), default=100),
            "maxRetry": int(mongo_cfg.get("maxRetry", 10)),
        },
        "redis": {
            "address": redis_addr,
            "username": str(redis_cfg.get("username", "")),
            "password": _first_non_empty(env.get("COHAVORA_REDIS_PASSWORD"), redis_cfg.get("password"), default=""),
            "enablePipeline": bool(redis_cfg.get("enablePipeline", False)),
            "clusterMode": bool(redis_cfg.get("clusterMode", False)),
            "db": int(redis_cfg.get("db", 0)),
            "maxRetry": int(redis_cfg.get("maxRetry", 10)),
        },
        "livekit": {
            "url": lk_urls,
            "innerURL": _first_non_empty(livekit_cfg.get("innerURL"), default="http://127.0.0.1:17883"),
            "signalListen": _first_non_empty(livekit_cfg.get("signalListen"), default=":17880"),
            "signalVersions": lk_versions,
            "apiKey": _first_non_empty(env.get("COHAVORA_LIVEKIT_API_KEY"), livekit_cfg.get("apiKey"), default=""),
            "apiSecret": _first_non_empty(env.get("COHAVORA_LIVEKIT_API_SECRET"), livekit_cfg.get("apiSecret"), default=""),
            "joinTokenExpireSeconds": _first_pos_int(livekit_cfg.get("joinTokenExpireSeconds"), default=21600),
            "emptyTimeoutSeconds": _first_pos_int(livekit_cfg.get("emptyTimeoutSeconds"), default=300),
        },
        "push": _build_push_section(_as_dict(rpc_meeting_cfg.get("push"))),
        "log": {
            "storageLocation": str(log_cfg.get("storageLocation", "./logs/")),
            "rotationTime": _first_pos_int(log_cfg.get("rotationTime"), default=24),
            "remainRotationCount": _first_pos_int(log_cfg.get("remainRotationCount"), default=7),
            "remainLogLevel": _first_pos_int(log_cfg.get("remainLogLevel"), default=4),
            "isStdout": bool(log_cfg.get("isStdout", False)),
            "isJson": bool(log_cfg.get("isJson", False)),
            "isSimplify": bool(log_cfg.get("isSimplify", True)),
            "withStack": bool(log_cfg.get("withStack", False)),
        },
    }


def write_server_yaml(data: dict[str, Any], output_path: Path) -> None:
    """Write migrated configuration deterministically to output_path."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    header = "# SPDX-License-Identifier: Apache-2.0\n# Generated by scripts/migrate_legacy_config.py\n"
    dumped = yaml.safe_dump(data, sort_keys=False, allow_unicode=True, default_flow_style=False)
    output_path.write_text(header + dumped, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Migrate legacy multi-file YAML config directory into server.yml.")
    parser.add_argument("--input", required=True, type=Path, help="Legacy config/ directory path")
    parser.add_argument("--output", required=True, type=Path, help="Output unified server.yml path")
    parser.add_argument("--env-file", required=False, type=Path, default=None, help="Optional .env file path")
    args = parser.parse_args(argv)

    result = migrate_legacy_config(args.input, env_file=args.env_file)
    write_server_yaml(result, args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
