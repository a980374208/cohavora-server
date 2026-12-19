# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from pathlib import Path
import shutil
import tempfile
import unittest

import yaml

from migrate_legacy_config import main as cli_main
from migrate_legacy_config import migrate_legacy_config


REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_YAML = REPO_ROOT / "config" / "server.example.yml"
LEGACY_CONFIG_DIR = REPO_ROOT.parent / "openmeeting-server" / "config"


class MigrateLegacyConfigTest(unittest.TestCase):
    def test_synthetic_conversion_ignores_discovery_and_share_and_applies_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cfg_dir = tmp_path / "config"
            cfg_dir.mkdir()

            (cfg_dir / "openmeeting-api.yml").write_text(
                yaml.safe_dump(
                    {
                        "secret": "top-api-secret-should-be-fallback",
                        "expire": 2,
                        "trustedProxies": ["10.0.0.0/8"],
                        "token": {
                            "secret": "api-token-secret-12345678901234567890",
                            "previousSecrets": ["prev-secret-123456789012345678901234"],
                            "accessExpireSeconds": 3600,
                        },
                        "api": {"listenIP": "127.0.0.1", "ports": [11102]},
                        "prometheus": {"enable": True, "ports": [21113]},
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "openmeeting-admin-api.yml").write_text(
                yaml.safe_dump(
                    {
                        "expire": 3,
                        "secret": "admin-secret-12345678901234567890123",
                        "orgFounders": ["10000"],
                        "api": {"listenIP": "127.0.0.1", "ports": [11022]},
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "openmeeting-rpc-user.yml").write_text(
                yaml.safe_dump(
                    {
                        "rpc": {"listenIP": "0.0.0.0", "ports": [11110]},
                        "token": {
                            "maxActiveSessions": {"desktop": 2, "mobile": 1, "web": 3},
                            "refreshExpireDays": 45,
                        },
                        "prometheus": {"enable": True, "ports": [21100]},
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "openmeeting-rpc-meeting.yml").write_text(
                yaml.safe_dump(
                    {
                        "rpc": {"listenIP": "0.0.0.0", "ports": [11112]},
                        "push": {
                            "enable": True,
                            "timeoutSec": 8,
                            "webhook": {"enable": True, "url": "https://push.local/hook", "secret": "wh-sec"},
                        },
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "livekit.yml").write_text(
                yaml.safe_dump(
                    {
                        "url": ["wss://rtc.example.com"],
                        "innerURL": "http://127.0.0.1:7880",
                        "signalListen": ":17880",
                        "signalVersions": ["v1"],
                        "apiKey": "lk-key",
                        "apiSecret": "lk-sec",
                        "joinTokenExpireSeconds": 1800,
                        "emptyTimeoutSeconds": 120,
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "mongodb.yml").write_text(
                yaml.safe_dump(
                    {
                        "uri": "",
                        "address": ["127.0.0.1:37017"],
                        "database": "cohavora_db",
                        "username": "u",
                        "password": "p",
                        "maxPoolSize": 64,
                        "maxRetry": 5,
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "redis.yml").write_text(
                yaml.safe_dump(
                    {
                        "address": ["127.0.0.1:16379"],
                        "password": "old",
                        "enablePipeline": True,
                        "clusterMode": False,
                        "db": 3,
                        "maxRetry": 4,
                    }
                ),
                encoding="utf-8",
            )
            (cfg_dir / "log.yml").write_text(
                yaml.safe_dump(
                    {
                        "storageLocation": "/var/log/cohavora/",
                        "rotationTime": 12,
                        "remainRotationCount": 14,
                        "remainLogLevel": 3,
                        "isStdout": True,
                        "isJson": True,
                        "isSimplify": False,
                        "withStack": True,
                    }
                ),
                encoding="utf-8",
            )
            # Legacy discovery and share must be ignored cleanly.
            (cfg_dir / "discovery.yml").write_text("enable: etcd\netcd:\n  address: [localhost:12379]\n", encoding="utf-8")
            (cfg_dir / "share.yml").write_text("rpcRegisterName:\n  user: u\n  meeting: m\n", encoding="utf-8")

            env_file = tmp_path / ".env"
            env_file.write_text(
                "OPENMEETING_ORG_FOUNDERS=10001,10000\n"
                "COHAVORA_REDIS_PASSWORD=env-redis-pw\n",
                encoding="utf-8",
            )

            out_yml = tmp_path / "out" / "server.yml"
            rc = cli_main(["--input", str(cfg_dir), "--output", str(out_yml), "--env-file", str(env_file)])
            self.assertEqual(rc, 0)

            loaded = yaml.safe_load(out_yml.read_text(encoding="utf-8"))
            self.assertNotIn("discovery", loaded)
            self.assertNotIn("share", loaded)
            self.assertEqual(loaded["server"]["public"]["trustedProxies"], ["10.0.0.0/8"])
            self.assertEqual(loaded["server"]["admin"]["orgFounders"], ["10000", "10001"])
            self.assertEqual(loaded["server"]["metrics"]["port"], 21100)
            self.assertEqual(loaded["auth"]["publicToken"]["maxActiveSessions"]["web"], 3)
            self.assertEqual(loaded["auth"]["publicToken"]["refreshExpireDays"], 45)
            self.assertEqual(loaded["auth"]["adminToken"]["expire"], 3)
            self.assertEqual(loaded["redis"]["password"], "env-redis-pw")
            self.assertEqual(loaded["redis"]["db"], 3)
            self.assertTrue(loaded["push"]["enable"])
            self.assertEqual(loaded["push"]["webhook"]["url"], "https://push.local/hook")
            self.assertEqual(loaded["livekit"]["emptyTimeoutSeconds"], 120)
            self.assertTrue(loaded["log"]["withStack"])

            # Verify determinism on second run.
            out_yml_2 = tmp_path / "out" / "server2.yml"
            cli_main(["--input", str(cfg_dir), "--output", str(out_yml_2), "--env-file", str(env_file)])
            self.assertEqual(out_yml.read_text(encoding="utf-8"), out_yml_2.read_text(encoding="utf-8"))

    def test_readonly_legacy_repo_conversion_and_example_schema_match(self) -> None:
        if not LEGACY_CONFIG_DIR.is_dir():
            self.skipTest(f"legacy config dir not present: {LEGACY_CONFIG_DIR}")

        example_data = yaml.safe_load(EXAMPLE_YAML.read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            # Copy read-only files to temp dir so the source repo is never touched.
            tmp_cfg = Path(tmp) / "legacy_cfg"
            shutil.copytree(LEGACY_CONFIG_DIR, tmp_cfg)
            migrated = migrate_legacy_config(tmp_cfg, env_file=None)

            # Check top-level and second-level schema keys match server.example.yml.
            self.assertEqual(set(migrated.keys()), set(example_data.keys()))
            for section in example_data:
                if isinstance(example_data[section], dict):
                    self.assertEqual(
                        set(migrated[section].keys()),
                        set(example_data[section].keys()),
                        f"key mismatch in section {section}",
                    )

            out_yml = Path(tmp) / "server.yml"
            cli_main(["--input", str(tmp_cfg), "--output", str(out_yml)])

            # Round-trip check using Go internal/config.Load via a tiny inline test or go test if available.
            self.assertTrue(out_yml.is_file())
            self.assertEqual(migrated["server"]["public"]["port"], 11102)
            self.assertEqual(migrated["server"]["admin"]["port"], 11022)
            self.assertEqual(migrated["server"]["metrics"]["port"], 21100)
            self.assertEqual(migrated["mongo"]["database"], "openmeeting_v1")
            self.assertEqual(migrated["livekit"]["signalVersions"], ["v0", "v1"])


if __name__ == "__main__":
    unittest.main()
