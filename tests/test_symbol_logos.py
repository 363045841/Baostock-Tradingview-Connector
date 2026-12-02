"""品牌图标代理：只转发 logoid 查询，校验市场与代码并统一错误信封。"""

import json
import unittest
from unittest.mock import MagicMock, patch

import requests

from api.market_data_v1 import fetch_symbol_logos


class SymbolLogosProxyTest(unittest.TestCase):
    """验证 TV 扫描接口的代理边界与响应封装。"""

    def test_proxies_logoid_lookup_and_returns_rows(self):
        """成功时只向 TV 请求 logoid，并按 V1 信封返回行。"""
        upstream = MagicMock(
            status_code=200,
            json=lambda: {"data": [{"s": "SZSE:000001", "d": ["pingan"]}]},
        )
        with patch("api.market_data_v1.requests.post", return_value=upstream) as post:
            result = fetch_symbol_logos(
                "china",
                {"symbols": {"tickers": ["SZSE:000001"]}, "columns": ["logoid"]},
            )

        self.assertIn("requestId", result)
        self.assertEqual(result["data"], [{"s": "SZSE:000001", "d": ["pingan"]}])
        args, kwargs = post.call_args
        self.assertEqual(args[0], "https://scanner.tradingview.com/china/scan")
        self.assertEqual(kwargs["json"], {"symbols": {"tickers": ["SZSE:000001"]}, "columns": ["logoid"]})
        self.assertEqual(kwargs["timeout"], 10)
        self.assertIn("Chrome", kwargs["headers"]["User-Agent"])

    def test_rejects_unknown_market_and_invalid_ticker(self):
        """市场白名单与代码格式都在发请求前拒绝。"""
        cases = [
            ("crypto", {"symbols": {"tickers": ["BINANCE:BTCUSDT"]}}),
            ("china", {"symbols": {"tickers": []}}),
            ("china", {"symbols": {"tickers": ["bad ticker"]}}),
            ("china", {"symbols": {"tickers": ["SSE:600519"] * 81}}),
        ]
        with patch("api.market_data_v1.requests.post") as post:
            for market, body in cases:
                response = fetch_symbol_logos(market, body)
                payload = json.loads(response.body)
                self.assertEqual(response.status_code, 400)
                self.assertEqual(payload["error"]["code"], "INVALID_REQUEST")
        post.assert_not_called()

    def test_maps_upstream_errors_to_unavailable(self):
        """限流、非 200 与网络异常统一映射成 502。"""
        with patch(
            "api.market_data_v1.requests.post",
            return_value=MagicMock(status_code=429),
        ):
            response = fetch_symbol_logos("china", {"symbols": {"tickers": ["SSE:600519"]}})
            self.assertEqual(response.status_code, 502)
            self.assertEqual(json.loads(response.body)["error"]["code"], "UPSTREAM_UNAVAILABLE")

        with patch(
            "api.market_data_v1.requests.post",
            side_effect=requests.RequestException("boom"),
        ):
            response = fetch_symbol_logos("china", {"symbols": {"tickers": ["SSE:600519"]}})
            self.assertEqual(response.status_code, 502)
            self.assertEqual(json.loads(response.body)["error"]["code"], "UPSTREAM_UNAVAILABLE")
