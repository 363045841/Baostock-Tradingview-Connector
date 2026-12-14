"""Baostock 周/月线字段集与 V1 周线响应的无网络单元测试。"""

from datetime import date, timedelta
from unittest.mock import patch
import unittest

import stock_service
from api.market_data_v1 import fetch_bars


class _FakeResult:
    """模拟 baostock 查询结果集。"""

    def __init__(self, fields: str, rows: list[list[str]]) -> None:
        self.fields = fields.split(",")
        self._rows = rows
        self._index = -1
        self.error_code = "0"
        self.error_msg = ""

    def next(self) -> bool:
        self._index += 1
        return self._index < len(self._rows)

    def get_row_data(self) -> list[str]:
        return self._rows[self._index]


class _FakeBaostock:
    """模拟 baostock 模块，并校验不同周期允许的字段。"""

    ALLOWED_FIELDS = {
        "d": {"date", "code", "open", "high", "low", "close", "preclose", "volume", "amount", "adjustflag", "turn", "tradestatus", "pctChg", "isST"},
        "w": {"date", "code", "open", "high", "low", "close", "volume", "amount", "adjustflag", "turn", "pctChg"},
        "m": {"date", "code", "open", "high", "low", "close", "volume", "amount", "adjustflag", "turn", "pctChg"},
        **{
            frequency: {"date", "time", "code", "open", "high", "low", "close", "volume", "amount", "adjustflag"}
            for frequency in ("5", "15", "30", "60")
        },
    }

    def __init__(self, rows: list[dict[str, str]] | None = None, error_msg: str = "") -> None:
        self.calls: list[tuple[tuple, dict]] = []
        self.logged_out = 0
        self._rows = rows or []
        self._error_msg = error_msg

    def login(self):
        return type("Login", (), {"error_code": "0", "error_msg": ""})()

    def logout(self) -> None:
        self.logged_out += 1

    def query_history_k_data_plus(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        fields = args[1]
        frequency = kwargs["frequency"]
        allowed = self.ALLOWED_FIELDS.get(frequency, set())
        requested = set(fields.split(","))
        if not requested <= allowed:
            raise AssertionError(f"unsupported fields for {frequency}: {sorted(requested - allowed)}")
        if self._error_msg:
            return type("Err", (), {"fields": [], "error_code": "10002", "error_msg": self._error_msg})()
        columns = fields.split(",")
        return _FakeResult(fields, [[row.get(column, "") for column in columns] for row in self._rows])


def _payload(period: str, limit: int) -> dict:
    """构造 V1 K 线请求体。"""
    return {
        "sourceId": "baostock",
        "instrument": {"id": "baostock:stock:sh:600000", "symbol": "sh.600000", "exchange": "SH"},
        "period": period,
        "adjustment": "none",
        "aggregation": "original",
        "limit": limit,
    }


def _weekly_rows(count: int) -> list[dict[str, str]]:
    """生成以 2026-12-11 为最后一根的周线模拟数据。"""
    last_friday = date(2026, 12, 11)
    rows = []
    for offset in range(count - 1, -1, -1):
        day = last_friday - timedelta(weeks=offset)
        rows.append({
            "date": day.isoformat(),
            "code": "sh.600000",
            "open": "10", "high": "11", "low": "9", "close": "10.5",
            "volume": "1000", "amount": "10500", "adjustflag": "3",
            "turn": "0.12", "pctChg": "1.5",
        })
    return rows


class BaostockFieldSelectionTest(unittest.TestCase):
    """验证默认字段按周期选择，且不请求上游不接受的字段。"""

    def _fetch_fields(self, frequency: str) -> tuple[str, str, _FakeBaostock]:
        fake = _FakeBaostock()
        with patch.object(stock_service, "bs", fake):
            result = stock_service.get_stock_k_data("sh.600000", "2024-12-14", "2026-12-14", frequency=frequency)
        self.assertTrue(result["success"])
        args, kwargs = fake.calls[0]
        self.assertEqual(kwargs["frequency"], frequency)
        self.assertEqual(fake.logged_out, 1)
        return args[1], args[0], fake

    def test_daily_keeps_existing_full_field_set(self):
        """日线保持原有字段集不变。"""
        fields, code, _ = self._fetch_fields("d")
        self.assertEqual(code, "sh.600000")
        self.assertEqual(
            fields,
            "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg,isST",
        )

    def test_weekly_and_monthly_fields_exclude_preclose_and_daily_only_fields(self):
        """周/月线字段集与 Baostock 文档一致，不含 preclose、isST、tradestatus。"""
        expected = "date,code,open,high,low,close,volume,amount,adjustflag,turn,pctChg"
        for frequency in ("w", "m"):
            with self.subTest(frequency=frequency):
                fields, _, _ = self._fetch_fields(frequency)
                names = set(fields.split(","))
                self.assertEqual(fields, expected)
                for unsupported in ("preclose", "isST", "tradestatus"):
                    self.assertNotIn(unsupported, names)

    def test_minute_fields_match_baostock_minute_contract(self):
        """分钟线使用带 time 的分钟字段集，不混入日线字段。"""
        expected = "date,time,code,open,high,low,close,volume,amount,adjustflag"
        for frequency in ("5", "15", "30", "60"):
            with self.subTest(frequency=frequency):
                fields, _, _ = self._fetch_fields(frequency)
                self.assertEqual(fields, expected)

    def test_explicit_fields_are_still_honored(self):
        """调用方显式传入 fields 时不改写。"""
        fake = _FakeBaostock()
        with patch.object(stock_service, "bs", fake):
            result = stock_service.get_stock_k_data(
                "sh.600000", "2024-12-14", "2026-12-14", frequency="d", fields="date,code,close"
            )
        self.assertTrue(result["success"])
        self.assertEqual(fake.calls[0][0][1], "date,code,close")


class BaostockWeeklyResponseTest(unittest.TestCase):
    """验证周线请求经过字段选择后能返回成功响应。"""

    def test_weekly_request_returns_success_with_reasonable_count(self):
        """周线请求返回成功结果且最新 limit 根条数正确。"""
        fake = _FakeBaostock(rows=_weekly_rows(120))
        with patch.object(stock_service, "bs", fake), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = fetch_bars(_payload("W", 104))
        self.assertIsInstance(result, dict)
        data = result["data"]
        self.assertEqual(data["period"], "W")
        self.assertEqual(len(data["items"]), 104)
        self.assertEqual(data["items"][0]["date"], "2024-12-20")
        self.assertEqual(data["items"][-1]["date"], "2026-12-11")
        self.assertEqual(data["olderData"], "unknown")
        requested_fields = set(fake.calls[0][0][1].split(","))
        self.assertNotIn("preclose", requested_fields)
        self.assertEqual(fake.logged_out, 1)

    def test_weekly_row_maps_supported_fields_without_fabricating_preclose(self):
        """周线返回项只包含 bars 契约字段，不输出或伪造数据源没有的 preclose。"""
        rows = _weekly_rows(3)
        fake = _FakeBaostock(rows=rows)
        with patch.object(stock_service, "bs", fake), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = fetch_bars(_payload("W", 3))
        items = result["data"]["items"]
        self.assertEqual(len(items), 3)
        for item in items:
            self.assertEqual(
                set(item),
                {"timestamp", "date", "open", "high", "low", "close", "volume", "turnover", "changePercent", "turnoverRate"},
            )
            self.assertEqual(item["turnover"], 10500.0)
            self.assertEqual(item["changePercent"], 1.5)
            self.assertEqual(item["turnoverRate"], 0.12)

    def test_weekly_upstream_field_error_is_reported_as_upstream_failure(self):
        """上游字段报错时如实失败，不做重试掩盖。"""
        fake = _FakeBaostock(error_msg="周线指标参数传入错误:preclose")
        with patch.object(stock_service, "bs", fake), patch(
            "api.market_data_v1._bar_window_end", return_value="2026-12-14"
        ):
            result = fetch_bars(_payload("W", 3))
        self.assertEqual(result.status_code, 502)
        self.assertEqual(fake.logged_out, 1)
        self.assertEqual(len(fake.calls), 1)


if __name__ == "__main__":
    unittest.main()
