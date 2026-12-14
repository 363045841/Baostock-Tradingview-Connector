"""V1 K 线游标分页的无网络单元测试。"""

import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch
import unittest

from api.market_data_v1 import (
    BarRequest,
    _baostock_history_starts,
    _fetch_baostock_bars,
    _fetch_finshare_bars,
    _fetch_tradingview_bars,
    _probe_baostock,
    _probe_tradingview,
    _TV_PERIOD_TO_TF,
    fetch_bars,
)
from data.base import KlineBar
from data.tradingview.source import _TF_MAP


def _request(source_id: str, **kwargs) -> BarRequest:
    """构造统一的 V1 K 线请求。"""
    return BarRequest.model_validate({
        "sourceId": source_id,
        "instrument": {"id": "id", "symbol": "sh.600000", "exchange": "SH"},
        "period": "D",
        "adjustment": "none",
        "limit": 2,
        **kwargs,
    })


class MarketDataV1BarsTest(unittest.TestCase):
    """验证各 V1 K 线源的游标语义一致。"""

    def test_baostock_initial_page_returns_latest_items_in_ascending_order(self):
        """首屏选取最新 N 根并按时间正序返回。"""
        rows = [
            {"date": "2024-01-03", "open": "3", "high": "3", "low": "3", "close": "3", "volume": "3"},
            {"date": "2024-01-01", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
            {"date": "2024-01-02", "open": "2", "high": "2", "low": "2", "close": "2", "volume": "2"},
        ]
        with patch("api.market_data_v1.get_stock_k_data", return_value={"success": True, "data": rows}) as fetch, patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock"))
        self.assertEqual([item["date"] for item in result["items"]], ["2024-01-02", "2024-01-03"])
        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.kwargs["start_date"], "2023-12-14")

    def test_baostock_recent_window_sufficient_does_not_backtrack(self):
        """近 3 年窗口已满足 limit 时只查一次，不再向更早年份扩窗。"""
        rows = [
            {"date": "2026-12-10", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
            {"date": "2026-12-11", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
            {"date": "2026-12-14", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
        ]
        with patch("api.market_data_v1.get_stock_k_data", return_value={"success": True, "data": rows}) as fetch, patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock"))
        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.kwargs["start_date"], "2023-12-14")
        self.assertEqual(fetch.call_args.kwargs["end_date"], "2026-12-14")
        self.assertEqual([item["date"] for item in result["items"]], ["2026-12-11", "2026-12-14"])
        self.assertEqual(result["olderData"], "unknown")

    def test_baostock_recent_window_insufficient_backtracks_to_ten_years(self):
        """近 3 年不足 limit 时向前扩到 10 年，并返回扩窗后的最近 limit 根。"""
        calls = []

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            calls.append((stock_code, start_date, end_date, frequency, adjustflag))
            if start_date == "2023-12-14":
                return {"success": True, "data": []}
            if start_date == "2016-12-14":
                return {"success": True, "data": [
                    {"date": "2018-01-02", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2018-01-03", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2018-01-04", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                ]}
            raise AssertionError(f"unexpected start_date: {start_date}")

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock"))
        self.assertEqual(
            calls,
            [
                ("sh.600000", "2023-12-14", "2026-12-14", "d", "3"),
                ("sh.600000", "2016-12-14", "2023-12-13", "d", "3"),
            ],
        )
        self.assertEqual([item["date"] for item in result["items"]], ["2018-01-03", "2018-01-04"])
        self.assertEqual(result["olderData"], "unknown")

    def test_baostock_backtracks_to_1990_until_exhausted(self):
        """近端不足时按连续、不重叠、不超过 7 年的切片回溯到 1990，仍不足则标记 exhausted。"""
        calls = []
        old_row = {"date": "1995-06-01", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"}

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            calls.append((start_date, end_date))
            in_range = start_date <= old_row["date"] <= end_date
            return {"success": True, "data": [old_row] if in_range else []}

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock"))
        self.assertEqual(
            calls,
            [
                ("2023-12-14", "2026-12-14"),
                ("2016-12-14", "2023-12-13"),
                ("2009-12-13", "2016-12-13"),
                ("2006-12-14", "2009-12-12"),
                ("1999-12-13", "2006-12-13"),
                ("1992-12-12", "1999-12-12"),
                ("1990-01-01", "1992-12-11"),
            ],
        )
        self.assertEqual([item["date"] for item in result["items"]], ["1995-06-01"])
        self.assertEqual(result["olderData"], "exhausted")

    def test_baostock_daily_slices_stay_within_single_page_and_are_contiguous(self):
        """日线不足 limit 时每次只追加更早的切片，单次跨度不超过 7 年且首尾相接。"""
        calls = []
        old_row = {"date": "2015-03-02", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"}

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            calls.append((start_date, end_date))
            in_range = start_date <= old_row["date"] <= end_date
            return {"success": True, "data": [old_row] if in_range else []}

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock", limit=1))
        self.assertEqual(
            calls,
            [
                ("2023-12-14", "2026-12-14"),
                ("2016-12-14", "2023-12-13"),
                ("2009-12-13", "2016-12-13"),
            ],
        )
        for (newer_start, _), (_, older_end) in zip(calls, calls[1:]):
            self.assertEqual(older_end, (date.fromisoformat(newer_start) - timedelta(days=1)).isoformat())
        self.assertEqual([item["date"] for item in result["items"]], ["2015-03-02"])
        self.assertEqual(result["olderData"], "unknown")

    def test_baostock_history_starts_are_calendar_based_and_clamped_to_1990(self):
        """回溯起点按日历年计算，闰日安全，不早于 1990-01-01 且按由近到远排列。"""
        self.assertEqual(
            _baostock_history_starts("2026-12-14"),
            ["2023-12-14", "2016-12-14", "2006-12-14", "1990-01-01"],
        )
        self.assertEqual(
            _baostock_history_starts("2024-02-29"),
            ["2021-02-28", "2014-02-28", "2004-02-29", "1990-01-01"],
        )
        self.assertEqual(
            _baostock_history_starts("2020-06-30"),
            ["2017-06-30", "2010-06-30", "2000-06-30", "1990-01-01"],
        )
        self.assertEqual(_baostock_history_starts("1992-05-01"), ["1990-01-01"])

    def test_baostock_cursor_page_anchors_window_to_cursor_and_expands(self):
        """游标分页的窗口终点取游标日期，近端窗口排除游标后不足 limit 时继续回溯。"""
        cursor = int(datetime(2020, 6, 30, tzinfo=timezone(timedelta(hours=8))).timestamp() * 1000)
        starts = []

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            starts.append((start_date, end_date))
            if start_date == "2017-06-30":
                return {"success": True, "data": [
                    {"date": "2020-06-29", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2020-06-30", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                ]}
            if start_date == "2010-06-30":
                return {"success": True, "data": [
                    {"date": "2016-01-04", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2017-06-29", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                ]}
            raise AssertionError(f"unexpected start_date: {start_date}")

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch):
            result = _fetch_baostock_bars(_request("baostock", beforeTimestamp=cursor))
        self.assertEqual(
            starts,
            [("2017-06-30", "2020-06-30"), ("2010-06-30", "2017-06-29")],
        )
        self.assertEqual([item["date"] for item in result["items"]], ["2017-06-29", "2020-06-29"])

    def test_baostock_weekly_widens_prefix_window_with_same_end_date(self):
        """周线回溯复用同一结束日期的前缀窗口，由上游按完整历史重算周期聚合。"""
        calls = []

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            calls.append((start_date, end_date, frequency))
            if start_date == "2023-12-14":
                return {"success": True, "data": [
                    {"date": "2026-12-04", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2026-12-11", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                ]}
            if start_date == "2016-12-14":
                return {"success": True, "data": [
                    {"date": "2016-12-30", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2026-12-04", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                    {"date": "2026-12-11", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
                ]}
            raise AssertionError(f"unexpected start_date: {start_date}")

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = _fetch_baostock_bars(_request("baostock", period="W", limit=3))
        self.assertEqual(
            calls,
            [
                ("2023-12-14", "2026-12-14", "w"),
                ("2016-12-14", "2026-12-14", "w"),
            ],
        )
        self.assertEqual(
            [item["date"] for item in result["items"]],
            ["2016-12-30", "2026-12-04", "2026-12-11"],
        )

    def test_baostock_intraday_keeps_original_single_estimated_window(self):
        """分钟线不走日/周/月线渐进回溯，仍只按原估算窗口查询一次。"""
        rows = [
            {"time": "20261214093000000", "date": "2026-12-14", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
        ]
        with patch("api.market_data_v1.get_stock_k_data", return_value={"success": True, "data": rows}) as fetch, patch(
            "api.market_data_v1._bar_window_start", return_value="2026-12-10",
        ) as window_start, patch("api.market_data_v1._bar_window_end", return_value="2026-12-14"):
            result = _fetch_baostock_bars(_request("baostock", period="5", limit=1))
        window_start.assert_called_once_with(None, 1, "5")
        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.kwargs["start_date"], "2026-12-10")
        self.assertEqual(fetch.call_args.kwargs["frequency"], "5")
        self.assertEqual(len(result["items"]), 1)

    def test_finshare_cursor_is_exclusive_and_returns_previous_page_ascending(self):
        """游标不包含自身，上一页仍保持时间正序。"""
        items = [
            {"timestamp": 3_000, "date": "1970-01-01"},
            {"timestamp": 1_000, "date": "1970-01-01"},
            {"timestamp": 2_000, "date": "1970-01-01"},
        ]
        request = _request(
            "finshare",
            beforeTimestamp=3_000,
            instrument={"id": "id", "symbol": "CU0", "exchange": "SHFE"},
        )
        with patch("api.market_data_v1.fetch_finshare_bars", return_value=items):
            result = _fetch_finshare_bars(request)
        self.assertEqual([item["timestamp"] for item in result["items"]], [1_000, 2_000])

    def test_tradingview_uses_latest_snapshot_and_applies_cursor(self):
        """TradingView 的 latest-n-bars SDK 结果在服务层做游标筛选。"""
        bars = [
            KlineBar(seq=1, ts_open=1_000, open=1, high=1, low=1, close=1, volume=1, closed=True),
            KlineBar(seq=2, ts_open=2_000, open=2, high=2, low=2, close=2, volume=2, closed=True),
            KlineBar(seq=3, ts_open=3_000, open=3, high=3, low=3, close=3, volume=3, closed=True),
        ]
        source = unittest.mock.MagicMock()
        source.latest_snapshot.return_value = bars
        with patch("api.market_data_v1.TradingViewSource", return_value=source):
            result = _fetch_tradingview_bars(_request("tradingview", beforeTimestamp=3_000))
        self.assertEqual([item["timestamp"] for item in result["items"]], [1_000, 2_000])
        source.latest_snapshot.assert_called_once()

    def test_tradingview_four_hour_period_maps_to_4h_timeframe(self):
        """4 小时周期走 tvDatafeed 的 4h 档位，而不是只停留在能力声明里。"""
        bars = [
            KlineBar(seq=1, ts_open=1_000, open=1, high=1, low=1, close=1, volume=1, closed=True),
        ]
        source = unittest.mock.MagicMock()
        source.latest_snapshot.return_value = bars
        with patch("api.market_data_v1.TradingViewSource", return_value=source):
            result = _fetch_tradingview_bars(_request("tradingview", period="240"))
        source.subscribe.assert_called_once_with("sh.600000", "4h")
        self.assertEqual(result["period"], "240")

    def test_tradingview_period_mapping_targets_supported_timeframes(self):
        """能力声明里的每个周期都必须映射到数据源真实支持的 timeframe。"""
        self.assertLessEqual(set(_TV_PERIOD_TO_TF.values()), set(_TF_MAP))

    def test_invalid_limit_returns_v1_invalid_request_response(self):
        """请求模型校验失败也返回 V1 标准错误码。"""
        response = fetch_bars({
            "sourceId": "baostock",
            "instrument": {"id": "id", "symbol": "sh.600000", "exchange": "SH"},
            "period": "D",
            "adjustment": "none",
            "limit": 0,
        })
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.body)["error"]["code"], "INVALID_REQUEST")

    def test_legacy_date_range_fields_are_rejected(self):
        """已移除的日期范围参数不能被静默兼容。"""
        response = fetch_bars({
            "sourceId": "baostock",
            "instrument": {"id": "id", "symbol": "sh.600000", "exchange": "SH"},
            "period": "D",
            "adjustment": "none",
            "limit": 2,
            "from": 1_000,
            "to": 2_000,
        })
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.body)["error"]["code"], "INVALID_REQUEST")

    def test_client_payload_with_bar_aggregation_and_cursor_is_accepted(self):
        """前端固定携带 aggregation / beforeTimestamp，必须被接受并回显聚合口径。"""
        rows = [
            {"date": "2016-01-04", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "1"},
        ]

        def fake_fetch(stock_code, start_date, end_date, frequency, adjustflag):
            in_range = start_date <= rows[0]["date"] <= end_date
            return {"success": True, "data": rows if in_range else []}

        with patch("api.market_data_v1.get_stock_k_data", side_effect=fake_fetch):
            result = fetch_bars({
                "sourceId": "baostock",
                "instrument": {"id": "id", "symbol": "sh.600000", "exchange": "SH"},
                "period": "D",
                "adjustment": "none",
                "aggregation": "original",
                "limit": 2,
                "beforeTimestamp": 1_735_603_200_000,
            })
        self.assertEqual(result["data"]["aggregation"], "original")
        self.assertEqual([item["date"] for item in result["data"]["items"]], ["2016-01-04"])
        self.assertEqual(result["data"]["olderData"], "exhausted")


class MarketDataV1ProbeTest(unittest.TestCase):
    """验证源级能力与实际数据源能力保持一致。"""

    def test_baostock_probe_declares_bar_capabilities(self):
        """Baostock probe 必须声明 stock K 线能力，否则会被前端路由剔除。"""
        login = unittest.mock.MagicMock(error_code="0", error_msg="")
        with patch("api.market_data_v1.bs") as baostock:
            baostock.login.return_value = login
            result = _probe_baostock()
        self.assertEqual(result["status"], "online")
        self.assertIn("stock", result["capabilities"]["instrumentTypes"])
        self.assertIn("D", result["capabilities"]["bars"]["periods"])
        self.assertIn("qfq", result["capabilities"]["bars"]["adjustments"])

    def test_tradingview_probe_declares_bar_capabilities(self):
        """TradingView probe 必须声明 K 线能力，供前端路由筛选 Provider。"""
        with patch.dict("sys.modules", {"tvDatafeed": unittest.mock.MagicMock()}):
            result = _probe_tradingview()
        self.assertEqual(result["status"], "online")
        self.assertIn("index", result["capabilities"]["instrumentTypes"])
        self.assertIn("D", result["capabilities"]["bars"]["periods"])
        self.assertIn("240", result["capabilities"]["bars"]["periods"])
        self.assertIn("none", result["capabilities"]["bars"]["adjustments"])
