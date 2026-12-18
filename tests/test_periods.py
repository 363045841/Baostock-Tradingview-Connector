# 周期契约守卫：Baostock 与 TradingView 的能力声明必须从各自唯一周期表派生。
import unittest

from api.market_data_v1 import (
    _BAOSTOCK_BAR_PERIODS,
    _BAOSTOCK_PERIOD_TO_FREQ,
    _TV_PERIOD_SPECS,
    _TV_PERIODS,
)


class PeriodContractTest(unittest.TestCase):
    """验证能力声明与周期翻译表同源。"""

    def test_baostock_declaration_matches_translation_map(self):
        """Baostock 能力声明必须恰好等于请求翻译表的键集合。"""
        self.assertEqual(_BAOSTOCK_BAR_PERIODS, list(_BAOSTOCK_PERIOD_TO_FREQ))

    def test_tradingview_declaration_matches_translation_map(self):
        """TradingView 能力声明必须恰好等于周期规格表的键集合。"""
        self.assertEqual(_TV_PERIODS, list(_TV_PERIOD_SPECS))
        for spec in _TV_PERIOD_SPECS.values():
            self.assertIn("timeframe", spec)
            self.assertGreater(spec["bars_per_day"], 0)
