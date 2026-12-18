"""Connector 出站网络配置：持久化、契约校验与环境变量解析。

代理配置归 Connector 自己所有：持久化在 `<data_root>/network.json`，缺省为
`direct`（直连，标准 HTTP_PROXY / HTTPS_PROXY / NO_PROXY 仅在显式选择 `environment` 时生效）。manual 失败不会回退直连。
本模块不依赖 Web 框架，供 FastAPI 路由与出网模块共用。
"""
from __future__ import annotations

import ipaddress
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

from pydantic import ValidationError

from api.connector_models import ConnectorNetworkConfig as WireConnectorNetworkConfig

_ENV_KEYS = ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy")


def default_config() -> dict[str, Any]:
    """配置文件缺失时的显式缺省配置。"""
    return {"mode": "direct"}


def parse_config(raw: Any) -> dict[str, Any]:
    """严格校验网络配置对象；Schema 生成模型校验失败转为 ValueError。"""
    if isinstance(raw, dict) and isinstance(raw.get("proxy"), dict) and isinstance(raw["proxy"].get("port"), bool):
        raise ValueError("proxy.port 必须是 1-65535 的整数")
    try:
        config = WireConnectorNetworkConfig.model_validate(raw).model_dump(mode="json")
    except ValidationError as exc:
        raise ValueError(str(exc)) from exc
    if config["mode"] == "manual":
        host = config["proxy"]["host"]
        if host != host.strip() or any(ch.isspace() or ch == "/" for ch in host):
            raise ValueError("proxy.host 必须是主机名或 IP，不含空白、端口与路径")
    return config


def _config_path(root_dir: Path) -> Path:
    return root_dir / "network.json"


def read_config(root_dir: Path) -> dict[str, Any]:
    """读取网络配置；文件不存在返回缺省配置，损坏时显式报错。"""
    path = _config_path(root_dir)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return default_config()
    except OSError as exc:
        raise ValueError(f"读取 network.json 失败：{exc}") from exc
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError("network.json 不是合法 JSON") from exc
    return parse_config(raw)


def write_config(root_dir: Path, raw: Any) -> dict[str, Any]:
    """校验并原子写入 network.json。"""
    config = parse_config(raw)
    root_dir.mkdir(parents=True, exist_ok=True)
    path = _config_path(root_dir)
    data = json.dumps(config, ensure_ascii=False, indent=2) + "\n"
    fd, temp_name = tempfile.mkstemp(prefix="network.", suffix=".tmp", dir=root_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(data)
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise
    return config


def _is_loopback(hostname: str) -> bool:
    if hostname.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname.strip("[]")).is_loopback
    except ValueError:
        return False


def _bypasses_no_proxy(hostname: str, no_proxy: str) -> bool:
    host = hostname.lower()
    for raw in no_proxy.split(","):
        entry = raw.strip().lower()
        if not entry:
            continue
        if entry == "*":
            return True
        if entry.startswith("["):
            if "]" in entry:
                entry = entry[1 : entry.index("]")]
        elif ":" in entry and entry.count(":") == 1:
            entry = entry.rsplit(":", 1)[0]
        entry = entry.lstrip(".")
        if entry and (host == entry or host.endswith(f".{entry}")):
            return True
    return False


def _parse_env_proxy(raw: str) -> str:
    parsed = urlsplit(raw)
    scheme = parsed.scheme.lower()
    if scheme == "http":
        normalized = "http"
        default_port = 80
    elif scheme in ("socks5", "socks5h"):
        # Python 出站库用 socks5h 语义表示远端域名解析。
        normalized = "socks5h"
        default_port = 1080
    else:
        raise ValueError(f"环境变量代理协议只支持 http / socks5：{raw}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("环境变量代理暂不支持用户名密码")
    hostname = parsed.hostname
    if not hostname:
        raise ValueError(f"环境变量代理缺少主机：{raw}")
    try:
        port = parsed.port or default_port
    except ValueError as exc:
        raise ValueError(f"环境变量代理端口无效：{raw}") from exc
    host_display = f"[{hostname}]" if ":" in hostname else hostname
    return f"{normalized}://{host_display}:{port}"


def config_proxy_url(config: Mapping[str, Any], target_url: str) -> str | None:
    """manual 模式下把端点转换为客户端代理 URL；非 manual 返回 None。"""
    if config.get("mode") != "manual":
        return None
    proxy = config["proxy"]
    scheme = "socks5h" if proxy["scheme"] == "socks5" else "http"
    host = proxy["host"]
    host_display = f"[{host}]" if ":" in host else host
    return f"{scheme}://{host_display}:{proxy['port']}"


def resolve_proxy_url(
    config: Mapping[str, Any],
    target_url: str,
    environ: Mapping[str, str] | None = None,
) -> str | None:
    """为单次目标 URL 解析生效代理 URL；返回 None 表示直连。"""
    env = os.environ if environ is None else environ
    mode = config.get("mode")
    if mode == "direct":
        return None
    if mode == "manual":
        return config_proxy_url(config, target_url)
    if mode != "environment":
        raise ValueError(f"mode 必须是 direct / environment / manual：{mode!r}")
    parsed_target = urlsplit(target_url)
    hostname = parsed_target.hostname or ""
    if not hostname:
        raise ValueError(f"目标地址缺少主机：{target_url}")
    if _is_loopback(hostname):
        return None
    no_proxy = env.get("NO_PROXY") or env.get("no_proxy") or ""
    if _bypasses_no_proxy(hostname, no_proxy):
        return None
    if parsed_target.scheme.lower() == "https":
        raw = (
            env.get("HTTPS_PROXY")
            or env.get("https_proxy")
            or env.get("HTTP_PROXY")
            or env.get("http_proxy")
            or ""
        )
    else:
        raw = env.get("HTTP_PROXY") or env.get("http_proxy") or ""
    raw = raw.strip()
    return None if not raw else _parse_env_proxy(raw)


class NetworkManager:
    """持有配置目录与当前快照，是连接器出站网络配置的唯一所有者。"""

    def __init__(
        self,
        root_dir: Path,
        *,
        apply_environment: bool = False,
        environ: dict[str, str] | None = None,
    ) -> None:
        self.root_dir = root_dir
        self._apply_environment = apply_environment
        self._environ = os.environ if environ is None else environ
        self._original_env = {key: self._environ.get(key) for key in _ENV_KEYS}
        self._config = read_config(root_dir)
        self._apply()

    @property
    def config(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._config))

    @property
    def original_environ(self) -> Mapping[str, str]:
        """进程启动时的原始代理环境变量快照，用于 environment 模式解析。"""
        return {
            key: value
            for key, value in self._original_env.items()
            if value is not None
        }

    def update(self, raw: Any) -> dict[str, Any]:
        saved = write_config(self.root_dir, raw)
        self._config = saved
        self._apply()
        return self.config

    def resolve(self, target_url: str, environ: Mapping[str, str] | None = None) -> str | None:
        """解析目标 URL 的代理；environment 模式始终基于启动时原始环境。"""
        return resolve_proxy_url(self._config, target_url, environ or self._original_environ)

    def _apply(self) -> None:
        if not self._apply_environment:
            return
        # 环境变量模式原样保留进程环境；显式模式直接改写出站库读取的变量。
        for key in _ENV_KEYS:
            original = self._original_env.get(key)
            if original is None:
                self._environ.pop(key, None)
            else:
                self._environ[key] = original
        mode = self._config["mode"]
        if mode == "environment":
            return
        for key in _ENV_KEYS:
            self._environ.pop(key, None)
        if mode == "manual":
            proxy_url = config_proxy_url(self._config, "https://example.invalid")
            assert proxy_url is not None
            for key in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
                self._environ[key] = proxy_url
