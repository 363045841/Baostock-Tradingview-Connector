"""Connector 网络配置控制面与连通性测试（Baostock / TradingView）。

配置归本 Connector 所有：读写 `<data_root>/network.json`。控制接口只允许本机访问。
"""
from __future__ import annotations

import socket
import time
import uuid
from typing import Any
from urllib.parse import urlsplit

import requests
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from connector_network import (
    NetworkManager,
    parse_config,
    resolve_proxy_url,
)

NETWORK_PATH = "/api/v2/connector/network"
NETWORK_TEST_PATH = f"{NETWORK_PATH}/test"
TEST_TARGET = "https://scanner.tradingview.com/america/scan"
TEST_HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.tradingview.com/",
    "Origin": "https://www.tradingview.com",
}


def _success(data: Any) -> dict[str, Any]:
    return {"data": data, "requestId": uuid.uuid4().hex}


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"code": code, "message": message}, "requestId": uuid.uuid4().hex},
    )


def _is_loopback_address(host: str | None) -> bool:
    return host in ("127.0.0.1", "::1", "localhost")


def _is_loopback_host(host_header: str | None) -> bool:
    if not host_header:
        return False
    host = host_header
    if host.startswith("["):
        host = host[1 : host.find("]")] if "]" in host else host
    elif host.count(":") == 1:
        host = host.rsplit(":", 1)[0]
    return host.lower() in ("localhost", "127.0.0.1", "::1")


def _is_loopback_origin(origin: str | None) -> bool:
    if not origin:
        return True
    parsed = urlsplit(origin)
    if parsed.scheme not in ("http", "https"):
        return False
    return (parsed.hostname or "").lower() in ("localhost", "127.0.0.1", "::1")


def _guard(request: Request) -> JSONResponse | None:
    client = request.client.host if request.client else None
    if (
        not _is_loopback_address(client)
        or not _is_loopback_host(request.headers.get("host"))
        or not _is_loopback_origin(request.headers.get("origin"))
    ):
        return _error(403, "ACCESS_DENIED", "控制接口只允许本机访问")
    return None


def test_network_config(manager: NetworkManager, config: dict[str, Any]) -> dict[str, Any]:
    """用候选配置访问真实上游只读端点，按阶段返回成功耗时或失败原因。"""
    started = time.monotonic()
    try:
        proxy_url = resolve_proxy_url(config, TEST_TARGET, manager.original_environ)
    except ValueError as exc:
        return {"status": "failed", "stage": "proxy-connect", "message": str(exc)}
    if proxy_url is not None:
        parsed = urlsplit(proxy_url)
        try:
            with socket.create_connection((parsed.hostname or "", parsed.port or 80), timeout=5):
                pass
        except OSError as exc:
            return {
                "status": "failed",
                "stage": "proxy-connect",
                "message": f"代理不可用 {parsed.hostname}:{parsed.port}：{exc}",
            }
    session = requests.Session()
    session.trust_env = False
    if proxy_url is not None:
        session.proxies.update({"http": proxy_url, "https": proxy_url})
    try:
        response = session.post(
            TEST_TARGET,
            json={"symbols": {"tickers": ["NASDAQ:AAPL"]}, "columns": ["logoid"]},
            headers=TEST_HEADERS,
            timeout=8,
        )
    except requests.exceptions.ProxyError as exc:
        return {"status": "failed", "stage": "proxy-handshake", "message": str(exc)}
    except requests.RequestException as exc:
        return {"status": "failed", "stage": "upstream", "message": str(exc)}
    finally:
        session.close()
    if response.status_code >= 400:
        return {
            "status": "failed",
            "stage": "upstream",
            "message": f"上游返回 HTTP {response.status_code}",
        }
    return {"status": "ok", "latencyMs": int((time.monotonic() - started) * 1000)}


def create_network_router(manager: NetworkManager) -> APIRouter:
    """创建控制面路由；测试可注入独立 manager。"""
    router = APIRouter()

    @router.get(NETWORK_PATH)
    async def get_network(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        return _success(manager.config)

    @router.put(NETWORK_PATH)
    async def put_network(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        try:
            raw = await request.json()
        except ValueError:
            return _error(400, "INVALID_REQUEST", "请求体不是合法 JSON")
        try:
            saved = manager.update(raw)
        except ValueError as exc:
            return _error(400, "INVALID_REQUEST", str(exc))
        except OSError as exc:
            return _error(500, "INTERNAL", str(exc))
        _ = saved
        return Response(status_code=204)

    @router.post(NETWORK_TEST_PATH)
    async def post_network_test(request: Request) -> Any:
        denied = _guard(request)
        if denied is not None:
            return denied
        try:
            raw = await request.json()
            config = parse_config(raw)
        except ValueError as exc:
            return _error(400, "INVALID_REQUEST", str(exc))
        return _success(test_network_config(manager, config))

    return router
