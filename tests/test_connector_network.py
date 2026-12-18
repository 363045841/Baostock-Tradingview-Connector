"""Connector 出站网络配置：严格契约校验、持久化与环境变量解析。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from connector_network import (
    NetworkManager,
    parse_config,
    read_config,
    resolve_proxy_url,
    write_config,
)
from network_api import test_network_config


class NetworkConfigContractTest(unittest.TestCase):
    def test_valid_configs(self) -> None:
        cases = [
            ({"mode": "direct"}, {"mode": "direct"}),
            ({"mode": "environment"}, {"mode": "environment"}),
            (
                {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}},
                {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}},
            ),
            (
                {"mode": "manual", "proxy": {"scheme": "socks5", "host": "proxy.local", "port": 1080}},
                {"mode": "manual", "proxy": {"scheme": "socks5", "host": "proxy.local", "port": 1080}},
            ),
        ]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                self.assertEqual(parse_config(raw), expected)

    def test_invalid_configs_rejected(self) -> None:
        invalid = [
            None,
            [],
            {},
            {"mode": "system"},
            {"mode": "direct", "proxy": {"scheme": "http", "host": "h", "port": 1}},
            {"mode": "environment", "extra": True},
            {"mode": "manual"},
            {
                "mode": "manual",
                "proxy": {"scheme": "https", "host": "h", "port": 1},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "", "port": 1},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "h/path", "port": 1},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "h", "port": 0},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "h", "port": 65536},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "h", "port": True},
            },
            {
                "mode": "manual",
                "proxy": {"scheme": "http", "host": "h", "port": 1, "extra": 1},
            },
        ]
        for raw in invalid:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_config(raw)

    def test_read_write_roundtrip_and_corrupt_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(read_config(root), {"mode": "direct"})
            manual = {
                "mode": "manual",
                "proxy": {"scheme": "socks5", "host": "127.0.0.1", "port": 1080},
            }
            self.assertEqual(write_config(root, manual), manual)
            self.assertEqual(read_config(root), manual)
            (root / "network.json").write_text("{", encoding="utf-8")
            with self.assertRaises(ValueError):
                read_config(root)


class ProxyResolutionTest(unittest.TestCase):
    def test_resolution_matrix(self) -> None:
        target = "https://scanner.tradingview.com/america/scan"
        manual = {
            "mode": "manual",
            "proxy": {"scheme": "socks5", "host": "127.0.0.1", "port": 7890},
        }
        cases = [
            ({"mode": "direct"}, {"HTTPS_PROXY": "http://127.0.0.1:9000"}, target, None),
            (manual, {"HTTPS_PROXY": "http://127.0.0.1:9000"}, target, "socks5h://127.0.0.1:7890"),
            (
                {"mode": "environment"},
                {"HTTPS_PROXY": "http://127.0.0.1:7890"},
                target,
                "http://127.0.0.1:7890",
            ),
            (
                {"mode": "environment"},
                {"HTTP_PROXY": "http://127.0.0.1:7890"},
                target,
                "http://127.0.0.1:7890",
            ),
            (
                {"mode": "environment"},
                {"HTTPS_PROXY": "http://127.0.0.1:7890", "NO_PROXY": ".tradingview.com"},
                target,
                None,
            ),
            (
                {"mode": "environment"},
                {"HTTPS_PROXY": "http://127.0.0.1:7890"},
                "http://127.0.0.1:8000/health",
                None,
            ),
        ]
        for config, env, target_url, expected in cases:
            with self.subTest(config=config, env=env):
                self.assertEqual(resolve_proxy_url(config, target_url, env), expected)

    def test_invalid_environment_proxy_fails_explicitly(self) -> None:
        for raw in ("ftp://127.0.0.1:21", "http://user:pass@127.0.0.1:7890", "not a url"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                resolve_proxy_url(
                    {"mode": "environment"},
                    "https://scanner.tradingview.com/america/scan",
                    {"HTTPS_PROXY": raw},
                )


class NetworkManagerTest(unittest.TestCase):
    def test_manager_persists_and_applies_environment(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            env = {"PATH": "/bin"}
            manager = NetworkManager(Path(directory), apply_environment=True, environ=env)
            self.assertEqual(manager.config, {"mode": "direct"})
            self.assertNotIn("HTTPS_PROXY", env)
            manager.update(
                {"mode": "manual", "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 7890}}
            )
            self.assertEqual(env["HTTPS_PROXY"], "http://127.0.0.1:7890")
            self.assertEqual(env["HTTP_PROXY"], "http://127.0.0.1:7890")
            self.assertEqual(read_config(Path(directory)), manager.config)
            manager.update({"mode": "direct"})
            self.assertNotIn("HTTPS_PROXY", env)
            self.assertEqual(read_config(Path(directory)), {"mode": "direct"})
            with self.assertRaises(ValueError):
                manager.update({"mode": "manual"})

    def test_connectivity_test_reports_proxy_connect_without_outbound(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            manager = NetworkManager(Path(directory))
            result = test_network_config(
                manager,
                {
                    "mode": "manual",
                    "proxy": {"scheme": "http", "host": "127.0.0.1", "port": 1},
                },
            )
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["stage"], "proxy-connect")


if __name__ == "__main__":
    unittest.main()
