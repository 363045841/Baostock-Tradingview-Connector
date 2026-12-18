"""Baostock / TradingView V1 行情协议路由与字段转换。"""

from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import uuid4
import os
import re
from zoneinfo import ZoneInfo

import baostock as bs
import requests
from fastapi import APIRouter, Body, Path
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError

from . import protocol_models as pm

from stock_service import get_stock_k_data
from stock_directory import StockDirectoryError, search_stocks
from data.tradingview.config import load_proxy_config
from data.tradingview.source import TradingViewSource
from data.tradingview.market_defaults import tv_auto_probe_plan
from data.tradingview.symbol_lookup import lookup_tv_symbol_by_name
from data.finshare.source import fetch_bars as fetch_finshare_bars
from data.finshare.source import fetch_snapshot as fetch_finshare_snapshot
from data.finshare.source import search as search_finshare
from data.finshare.source import source_capabilities as finshare_capabilities

router = APIRouter()
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

# 数据源 ID
_SUPPORTED_SOURCES = frozenset({"baostock", "tradingview", "finshare"})

# TradingView 周期唯一事实来源：规范周期对应 tvDatafeed timeframe 与单日估算根数。
_TV_PERIOD_SPECS = {
    "1": {"timeframe": "1m", "bars_per_day": 390},
    "5": {"timeframe": "5m", "bars_per_day": 78},
    "15": {"timeframe": "15m", "bars_per_day": 26},
    "30": {"timeframe": "30m", "bars_per_day": 13},
    "60": {"timeframe": "1h", "bars_per_day": 6.5},
    "240": {"timeframe": "4h", "bars_per_day": 1.625},
    "D": {"timeframe": "1d", "bars_per_day": 1},
    "W": {"timeframe": "1w", "bars_per_day": 1 / 7},
    "M": {"timeframe": "1M", "bars_per_day": 1 / 30},
}
_TV_PERIODS = list(_TV_PERIOD_SPECS)
_TV_ADJUST_TO_TF = {"qfq": "dividends", "splits": "splits", "none": "none"}
_TV_SOURCE_CAPABILITIES = {
    "instrumentTypes": ["stock", "index", "forex", "crypto", "unknown"],
    "bars": {
        "periods": _TV_PERIODS,
        "adjustments": ["qfq", "splits", "none"],
    },
    "aggregations": ["original"],
    "liveBars": False,
    "timeShare": False,
}
_MAX_BAR_LIMIT = 5000

PROTOCOL_VERSION = "2"

_CN_MARKET_MODEL = {
    "id": "CN",
    "timeZone": "Asia/Shanghai",
    "dayBoundary": {"time": "00:00", "zone": "Asia/Shanghai"},
    "sessions": [{"open": 570, "close": 690}, {"open": 780, "close": 900}],
    "slotMinutes": 1,
    "defaultAggregation": "original",
    "supportedAggregations": ["original"],
    "pageLimit": _MAX_BAR_LIMIT,
    "tradingDays": [1, 2, 3, 4, 5],
}

_HK_MARKET_MODEL = {
    "id": "HK",
    "timeZone": "Asia/Hong_Kong",
    "dayBoundary": {"time": "00:00", "zone": "Asia/Hong_Kong"},
    "sessions": [{"open": 570, "close": 720}, {"open": 780, "close": 960}],
    "slotMinutes": 1,
    "defaultAggregation": "original",
    "supportedAggregations": ["original"],
    "pageLimit": _MAX_BAR_LIMIT,
    "tradingDays": [1, 2, 3, 4, 5],
}

_US_MARKET_MODEL = {
    "id": "US",
    "timeZone": "America/New_York",
    "dayBoundary": {"time": "00:00", "zone": "America/New_York"},
    "sessions": [{"open": 570, "close": 960}],
    "slotMinutes": 1,
    "defaultAggregation": "original",
    "supportedAggregations": ["original"],
    "pageLimit": _MAX_BAR_LIMIT,
    "tradingDays": [1, 2, 3, 4, 5],
}

_MARKET_MODELS_BY_SOURCE = {
    "baostock": [_CN_MARKET_MODEL],
    "finshare": [_CN_MARKET_MODEL],
    "tradingview": [_CN_MARKET_MODEL, _HK_MARKET_MODEL, _US_MARKET_MODEL],
}


# 请求/响应 DTO 使用 Schema 生成的协议模型。
InstrumentReference = pm.InstrumentReference
InstrumentSearchRequest = pm.InstrumentSearchRequest
BarRequest = pm.BarsRequest


class SnapshotRequest(BaseModel):
    """V1 期货实时快照请求。"""

    sourceId: str = Field(min_length=1)
    instrument: pm.InstrumentReference


def _provider_ref(instrument: pm.InstrumentReference) -> dict:
    """展开协议 ProviderRef RootModel 为普通字典。"""
    return dict(instrument.providerRef.root)


def _request_id() -> str:
    """生成请求追踪 ID。"""
    return str(uuid4())


def _success(data: object) -> dict[str, object]:
    """按协议生成的成功 envelope 输出。"""
    payload = (
        data.model_dump(mode="json", by_alias=True, exclude_unset=True)
        if hasattr(data, "model_dump")
        else data
    )
    return pm.SuccessEnvelope(data=payload, requestId=_request_id()).model_dump(
        mode="json", by_alias=True, exclude_unset=True
    )


def _failure(status: int, code: str, message: str) -> JSONResponse:
    """按协议生成的错误 envelope 输出。"""
    payload = pm.ErrorEnvelope(
        error=pm.ErrorBody(code=pm.ProtocolErrorCode(code), message=message),
        requestId=_request_id(),
    ).model_dump(mode="json", by_alias=True, exclude_unset=True)
    return JSONResponse(status_code=status, content=payload)


def _bar_item(**fields: object) -> dict[str, object]:
    """只保留有值字段，避免序列化出 null 违反协议可选字段语义。"""
    return {key: value for key, value in fields.items() if value is not None}


def _bars_data(items: list[dict[str, object]], limit: int) -> pm.BarsData:
    """按协议校验 K 线响应，非法字段显式按上游错误处理。"""
    try:
        return pm.BarsData.model_validate(
            {"items": items, "olderData": _older_data(len(items), limit)}
        )
    except ValidationError as exc:
        raise _UpstreamError(f"invalid bars payload: {exc}") from exc


def _search_data(items: list[dict[str, object]]) -> pm.InstrumentSearchData:
    """按协议校验搜索响应。"""
    try:
        return pm.InstrumentSearchData.model_validate({"items": items})
    except ValidationError as exc:
        raise _UpstreamError(f"invalid instrument payload: {exc}") from exc


def _source_error(source_id: str) -> Optional[JSONResponse]:
    """校验请求是否属于受支持的数据源。"""
    if source_id not in _SUPPORTED_SOURCES:
        return _failure(
            400, "INVALID_REQUEST", f"sourceId must be one of {sorted(_SUPPORTED_SOURCES)}"
        )
    return None


def _date_from_ms(value: int) -> str:
    """将 UTC 毫秒时间戳转换为上海时区日期。"""
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).astimezone(SHANGHAI_TZ).date().isoformat()


def _bar_window_start(before_timestamp: int | None, limit: int, period: str) -> str:
    """按周期估算满足分页请求所需的日期窗口起点。"""
    if period in {"D", "W", "M"}:
        # 日期型 SDK 没有 latest/offset 参数；读取完整日线历史才能覆盖到期或退市品种。
        return "1990-01-01"
    end = (
        datetime.fromtimestamp(before_timestamp / 1000, tz=timezone.utc).astimezone(SHANGHAI_TZ)
        if before_timestamp is not None
        else datetime.now(SHANGHAI_TZ)
    )
    days_per_bar = {
        "5": 1 / 16,
        "15": 1 / 5,
        "30": 1 / 2,
        "60": 1,
    }[period]
    return (end - timedelta(days=int(limit * days_per_bar) + 30)).date().isoformat()


def _bar_window_end(before_timestamp: int | None) -> str:
    """返回 SDK 日期范围的结束日期，实际游标排除在结果筛选时处理。"""
    if before_timestamp is None:
        return datetime.now(SHANGHAI_TZ).date().isoformat()
    return _date_from_ms(before_timestamp)


def _paginate_bars(items: list[dict], limit: int, before_timestamp: int | None) -> list[dict]:
    """排除游标及其后的 K 线，返回时间正序的最近一页。"""
    eligible = [
        item for item in items if before_timestamp is None or item["timestamp"] < before_timestamp
    ]
    eligible.sort(key=lambda item: item["timestamp"])
    return eligible[-limit:]


def _older_data(item_count: int, limit: int) -> str:
    """按返回根数判断游标之前是否还有历史；满页无法证明耗尽时保持 unknown。"""
    return "exhausted" if item_count < limit else "unknown"


def _tv_fetch_count(request: BarRequest) -> int:
    """按 TradingView 的仅 latest-n-bars 接口估算回溯所需根数。"""
    if request.beforeTimestamp is None:
        return request.limit
    cursor = datetime.fromtimestamp(request.beforeTimestamp / 1000, tz=timezone.utc)
    elapsed_days = max(0, (datetime.now(timezone.utc) - cursor).total_seconds() / 86400)
    period_spec = _TV_PERIOD_SPECS[request.period.root]
    estimated = int(elapsed_days * period_spec["bars_per_day"] * 1.2) + request.limit + 2
    return min(_MAX_BAR_LIMIT, max(request.limit, estimated))


# ---------- Baostock ----------

# Baostock 周期唯一事实来源：规范周期对应 baostock 查询 frequency；能力声明由键集合派生。
_BAOSTOCK_PERIOD_TO_FREQ = {
    "5": "5",
    "15": "15",
    "30": "30",
    "60": "60",
    "D": "d",
    "W": "w",
    "M": "m",
}
_BAOSTOCK_BAR_PERIODS = list(_BAOSTOCK_PERIOD_TO_FREQ)
_BAOSTOCK_BAR_ADJUSTMENTS = ["qfq", "hfq", "none"]
_BAOSTOCK_SOURCE_CAPABILITIES = {
    "instrumentTypes": ["stock"],
    "bars": {
        "periods": _BAOSTOCK_BAR_PERIODS,
        "adjustments": _BAOSTOCK_BAR_ADJUSTMENTS,
    },
    "aggregations": ["original"],
    "liveBars": False,
    "timeShare": False,
}


def _instrument(code: str, name: str) -> dict[str, object]:
    """将 Baostock 股票记录转换为 V1 品种描述。"""
    market, symbol = code.split(".", 1) if "." in code else ("", code)
    exchange = {"sh": "SH", "sz": "SZ", "bj": "BJ"}.get(market.lower(), market.upper())
    return {
        "id": f"baostock:stock:{market.lower()}:{symbol}",
        "sourceId": "baostock",
        "symbol": code,
        "name": name or symbol,
        "instrumentType": "stock",
        "exchange": exchange,
        "marketModelId": "CN",
        "currency": "CNY",
        "volumeUnit": "share",
        "providerRef": {"stockCode": code},
        "capabilities": {
            "bars": {
                "periods": _BAOSTOCK_BAR_PERIODS,
                "adjustments": _BAOSTOCK_BAR_ADJUSTMENTS,
            },
            "tradingCalendar": False,
            "timeShare": False,
        },
    }


def _timestamp_ms(item: dict[str, object]) -> int:
    """将 Baostock 日期或分钟时间转换为 UTC 毫秒时间戳。"""
    raw_time = str(item.get("time") or "")
    digits = "".join(char for char in raw_time if char.isdigit())
    if len(digits) >= 14:
        local = datetime.strptime(digits[:14], "%Y%m%d%H%M%S").replace(tzinfo=SHANGHAI_TZ)
    else:
        local = datetime.strptime(str(item["date"])[:10], "%Y-%m-%d").replace(tzinfo=SHANGHAI_TZ)
    return int(local.timestamp() * 1000)


def _number(value: object) -> Optional[float]:
    """将 Baostock 空字符串或数字转换为可选浮点数。"""
    if value is None or value == "":
        return None
    return float(value)


def _probe_baostock() -> dict:
    """探测 Baostock 登录状态。"""
    login = None
    try:
        login = bs.login()
        online = login.error_code == "0"
        data: dict[str, object] = {
            "status": "online" if online else "offline",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "capabilities": _BAOSTOCK_SOURCE_CAPABILITIES,
        }
        if not online:
            data["message"] = login.error_msg
        return data
    except Exception as exc:
        return {
            "status": "offline",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "message": str(exc),
            "capabilities": _BAOSTOCK_SOURCE_CAPABILITIES,
        }
    finally:
        if login is not None and login.error_code == "0":
            bs.logout()


def _search_baostock(request: InstrumentSearchRequest) -> pm.InstrumentSearchData:
    """按关键词搜索股票目录并映射为协议品种描述。"""
    allowed = {item.value for item in request.instrumentTypes} if request.instrumentTypes else None
    if allowed is not None and "stock" not in allowed:
        return _search_data([])
    try:
        entries = search_stocks(request.keyword, request.limit)
    except StockDirectoryError as exc:
        raise _UpstreamError(str(exc)) from exc
    return _search_data([_instrument(entry.code, entry.code_name) for entry in entries])

def _fetch_baostock_bars(request: BarRequest) -> pm.BarsData:
    """读取 Baostock 历史 K 线并映射为协议 BarsData。"""
    period = request.period.root
    adjustment = request.adjustment.value
    if adjustment == "splits":
        raise _CapabilityError("Baostock does not support splits adjustment")
    if request.aggregation != pm.BarAggregation.original:
        raise _CapabilityError("Baostock supports original aggregation only")
    frequency = _BAOSTOCK_PERIOD_TO_FREQ.get(period)
    if frequency is None:
        raise _CapabilityError(f"Baostock does not support {period}")
    ref = _provider_ref(request.instrument)
    stock_code = ref.get("stockCode")
    if not isinstance(stock_code, str) or not stock_code:
        raise _RequestError("instrument.providerRef.stockCode is required")
    result = get_stock_k_data(
        stock_code=stock_code,
        start_date=_bar_window_start(request.beforeTimestamp, request.limit, period),
        end_date=_bar_window_end(request.beforeTimestamp),
        frequency=frequency,
        adjustflag={"qfq": "2", "hfq": "1", "none": "3"}[adjustment],
    )
    if not result.get("success"):
        raise _UpstreamError(result.get("error_msg", "Baostock query failed"))
    items = []
    for row in result.get("data", []):
        timestamp = _timestamp_ms(row)
        items.append(
            _bar_item(
                timestamp=timestamp,
                open=_number(row.get("open")),
                high=_number(row.get("high")),
                low=_number(row.get("low")),
                close=_number(row.get("close")),
                volume=_number(row.get("volume")),
                turnover=_number(row.get("amount")),
                changePercent=_number(row.get("pctChg")),
                turnoverRate=_number(row.get("turn")),
            )
        )
    items = _paginate_bars(items, request.limit, request.beforeTimestamp)
    return _bars_data(items, request.limit)

# ---------- finshare 期货 ----------

def _probe_finshare() -> dict:
    """探测 finshare 期货数据源是否可用。"""
    try:
        import finshare  # noqa: F401

        return {
            "status": "online",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "capabilities": finshare_capabilities(),
        }
    except Exception as exc:
        return {
            "status": "offline",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "message": str(exc),
            "capabilities": finshare_capabilities(),
        }


def _search_finshare(request: InstrumentSearchRequest) -> pm.InstrumentSearchData:
    """搜索 finshare 期货目录并映射为协议品种描述。"""
    allowed = {item.value for item in request.instrumentTypes} if request.instrumentTypes else None
    if allowed is not None and "future" not in allowed:
        return _search_data([])
    return _search_data(search_finshare(request.keyword, request.limit))

def _fetch_finshare_bars(request: BarRequest) -> pm.BarsData:
    """读取 finshare 期货日线并映射为协议 BarsData。"""
    period = request.period.root
    adjustment = request.adjustment.value
    if period != "D" or adjustment != "none":
        raise _CapabilityError("finshare supports daily bars with none adjustment only")
    if request.aggregation != pm.BarAggregation.original:
        raise _CapabilityError("finshare supports original aggregation only")
    ref = _provider_ref(request.instrument)
    code = ref.get("futureCode")
    if not isinstance(code, str) or not code:
        raise _RequestError("instrument.providerRef.futureCode is required")
    try:
        raw_items = fetch_finshare_bars(
            code,
            _bar_window_start(request.beforeTimestamp, request.limit, period),
            _bar_window_end(request.beforeTimestamp),
        )
    except Exception as exc:
        raise _UpstreamError(str(exc)) from exc
    items = [
        _bar_item(
            timestamp=item.get("timestamp"),
            open=item.get("open"),
            high=item.get("high"),
            low=item.get("low"),
            close=item.get("close"),
            volume=item.get("volume"),
            turnover=item.get("turnover"),
        )
        for item in raw_items
    ]
    items = _paginate_bars(items, request.limit, request.beforeTimestamp)
    return _bars_data(items, request.limit)

def _fetch_finshare_snapshot(request: SnapshotRequest) -> dict:
    """读取 finshare 期货实时快照（provider 私有扩展端点）。"""
    ref = _provider_ref(request.instrument)
    code = ref.get("futureCode")
    if not isinstance(code, str) or not code:
        raise _RequestError("instrument.providerRef.futureCode is required")
    try:
        return {"instrumentId": request.instrument.id, **fetch_finshare_snapshot(code)}
    except Exception as exc:
        raise _UpstreamError(str(exc)) from exc

# ---------- TradingView ----------

def _tv_session(symbol: str, exchange: str) -> str:
    """按品种/交易所推断交易时段标识。"""
    from data.tradingview.market_defaults import (
        is_ashare_tv_request,
        is_hk_tv_request,
    )

    if is_ashare_tv_request(exchange, symbol):
        return "CN"
    if is_hk_tv_request(exchange, symbol):
        return "HK"
    return "US"


def _tv_instrument_type(symbol: str, exchange: str) -> str:
    """按品种/交易所推断品种类型。"""
    from data.tradingview.market_defaults import (
        _KNOWN_INDEX_TICKERS,
        is_ashare_tv_request,
        is_hk_tv_request,
        is_likely_crypto_symbol,
    )

    upper = symbol.upper()
    if upper in _KNOWN_INDEX_TICKERS:
        return "index"
    if upper in ("XAUUSD", "GOLD", "XAGUSD") or "/" in upper:
        return "forex"
    if is_likely_crypto_symbol(upper):
        return "crypto"
    if is_ashare_tv_request(exchange, symbol) or is_hk_tv_request(exchange, symbol):
        return "stock"
    return "unknown"


def _tv_instrument(symbol: str, exchange: str = "") -> dict[str, object]:
    """将 TradingView 代码转换为 V1 品种描述。"""
    sym = (symbol or "").strip()
    ex = (exchange or "").strip().upper()
    session = _tv_session(sym, ex)
    currency = {"CN": "CNY", "HK": "HKD"}.get(session, "USD")
    return {
        "id": f"tradingview:{ex or 'auto'}:{sym}",
        "sourceId": "tradingview",
        "symbol": sym,
        "name": sym,
        "instrumentType": _tv_instrument_type(sym, ex),
        "exchange": ex or "AUTO",
        "marketModelId": session,
        "currency": currency,
        "providerRef": {"exchange": ex, "symbol": sym},
        "capabilities": {
            "bars": {
                "periods": _TV_PERIODS,
                "adjustments": ["qfq", "splits", "none"],
            },
            "tradingCalendar": False,
            "timeShare": False,
        },
    }


def _probe_tradingview() -> dict:
    """探测 tvDatafeed 是否可用。"""
    try:
        import tvDatafeed  # noqa: F401

        return {
            "status": "online",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "capabilities": _TV_SOURCE_CAPABILITIES,
        }
    except Exception as exc:
        return {
            "status": "offline",
            "checkedAt": int(datetime.now(timezone.utc).timestamp() * 1000),
            "message": str(exc),
            "capabilities": _TV_SOURCE_CAPABILITIES,
        }


def _search_tradingview(request: InstrumentSearchRequest) -> pm.InstrumentSearchData:
    """按关键词自动探测并返回 TradingView 品种描述。"""
    keyword = request.keyword.strip()
    items = []
    seen = set()

    def add(symbol: str, exchange: str) -> None:
        key = f"{exchange}:{symbol}"
        if key in seen:
            return
        seen.add(key)
        items.append(_tv_instrument(symbol, exchange))

    hit = lookup_tv_symbol_by_name(keyword)
    if hit is not None:
        add(hit[1], hit[0])
    for ex, sym in tv_auto_probe_plan(keyword):
        add(sym, ex)
    if not items:
        add(keyword, "")
    if request.instrumentTypes:
        allowed = {item.value for item in request.instrumentTypes}
        items = [item for item in items if item.get("instrumentType") in allowed]
    return _search_data(items[: request.limit])

def _fetch_tradingview_bars(request: BarRequest) -> pm.BarsData:
    """通过 TradingView 读取历史 K 线并映射为协议 BarsData。"""
    period = request.period.root
    adjustment = request.adjustment.value
    if adjustment == "hfq":
        raise _CapabilityError("TradingView does not support hfq adjustment")
    period_spec = _TV_PERIOD_SPECS.get(period)
    timeframe = None if period_spec is None else period_spec["timeframe"]
    if timeframe is None:
        raise _CapabilityError(f"TradingView does not support {period}")
    adjust = _TV_ADJUST_TO_TF[adjustment]
    ref = _provider_ref(request.instrument)
    exchange = str(ref.get("exchange") or "")
    symbol = str(ref.get("symbol") or "")
    if not symbol:
        raise _RequestError("instrument.providerRef.symbol is required")
    try:
        src = TradingViewSource(adjust=adjust)
        src.connect()
        try:
            src.set_exchange(exchange)
            src.subscribe(symbol, timeframe)
            bars = src.latest_snapshot(_tv_fetch_count(request))
        finally:
            src.disconnect()
    except Exception as exc:
        raise _UpstreamError(str(exc)) from exc
    items = [
        _bar_item(
            timestamp=int(bar.ts_open),
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
        )
        for bar in bars
    ]
    items = _paginate_bars(items, request.limit, request.beforeTimestamp)
    return _bars_data(items, request.limit)

# ---------- 统一异常到错误响应 ----------

class _RequestError(Exception):
    """请求不合法。"""

    code = "INVALID_REQUEST"


class _CapabilityError(Exception):
    """请求能力不受支持。"""

    code = "UNSUPPORTED_CAPABILITY"


class _UpstreamError(Exception):
    """上游查询失败。"""

    code = "UPSTREAM_UNAVAILABLE"


def _dispatch(func, *args, **kwargs) -> dict | JSONResponse:
    """执行数据源处理函数，把领域异常转为 V1 错误响应。"""
    try:
        return _success(func(*args, **kwargs))
    except _RequestError as exc:
        return _failure(400, exc.code, str(exc))
    except _CapabilityError as exc:
        return _failure(400, exc.code, str(exc))
    except _UpstreamError as exc:
        return _failure(502, exc.code, str(exc))


_HANDLERS = {
    "probe": {"baostock": _probe_baostock, "tradingview": _probe_tradingview, "finshare": _probe_finshare},
    "search": {"baostock": _search_baostock, "tradingview": _search_tradingview, "finshare": _search_finshare},
    "bars": {"baostock": _fetch_baostock_bars, "tradingview": _fetch_tradingview_bars, "finshare": _fetch_finshare_bars},
}


@router.get("/api/v2/market-data/sources/{sourceId}/probe", response_model=None)
def probe_market_data_source(source_id: str = Path(alias="sourceId")) -> dict | JSONResponse:
    """探测数据源可用性并返回协议 ProbeData。"""
    error = _source_error(source_id)
    if error:
        return error
    raw = _HANDLERS["probe"][source_id]()
    payload: dict[str, object] = {
        "protocolVersion": PROTOCOL_VERSION,
        "status": raw["status"],
        "checkedAt": raw["checkedAt"],
        "marketModels": _MARKET_MODELS_BY_SOURCE[source_id],
        "capabilities": raw["capabilities"],
    }
    if raw.get("message"):
        payload["message"] = raw["message"]
    try:
        return _success(pm.ProbeData.model_validate(payload))
    except ValidationError as exc:
        return _failure(502, "INVALID_RESPONSE", f"probe payload does not match protocol: {exc}")


@router.post("/api/v2/market-data/instruments/search", response_model=None)
def search_instruments(request: dict = Body(...)) -> dict | JSONResponse:
    """搜索指定数据源的标准品种目录。"""
    try:
        parsed_request = pm.InstrumentSearchRequest.model_validate(request)
    except ValidationError as exc:
        return _failure(400, "INVALID_REQUEST", f"Invalid search request: {exc}")
    error = _source_error(parsed_request.sourceId)
    if error:
        return error
    return _dispatch(_HANDLERS["search"][parsed_request.sourceId], parsed_request)


@router.post("/api/v2/market-data/bars", response_model=None)
def fetch_bars(request: dict = Body(...)) -> dict | JSONResponse:
    """按 V1 请求读取数据源历史 K 线。"""
    try:
        parsed_request = pm.BarsRequest.model_validate(request)
    except ValidationError as exc:
        return _failure(400, "INVALID_REQUEST", f"Invalid bars request: {exc}")
    error = _source_error(parsed_request.sourceId)
    if error:
        return error
    return _dispatch(_HANDLERS["bars"][parsed_request.sourceId], parsed_request)


@router.post("/api/v2/market-data/timeshare")
def fetch_time_share(request: dict = Body(...)) -> JSONResponse:
    """当前所有数据源均不支持分时：先按协议校验请求，再返回 UNSUPPORTED_CAPABILITY。"""
    try:
        parsed_request = pm.TimeShareRequest.model_validate(request)
    except ValidationError as exc:
        return _failure(400, "INVALID_REQUEST", f"Invalid timeshare request: {exc}")
    error = _source_error(parsed_request.sourceId)
    if error:
        return error
    return _failure(
        400,
        "UNSUPPORTED_CAPABILITY",
        f"{parsed_request.sourceId} does not support timeshare",
    )


@router.post("/api/v2/market-data/snapshot", response_model=None)
def fetch_snapshot(request: SnapshotRequest = Body(...)) -> dict | JSONResponse:
    """读取数据源实时快照；当前由 finshare 提供期货快照。"""
    error = _source_error(request.sourceId)
    if error:
        return error
    if request.sourceId != "finshare":
        return _failure(400, "UNSUPPORTED_CAPABILITY", f"{request.sourceId} does not support snapshot")
    return _dispatch(_fetch_finshare_snapshot, request)


# ---------- TradingView 品牌图标代理 ----------

# 扫描接口按市场分路径；只开放前端实际使用的三个市场，避免变成任意路径代理。
_SCANNER_MARKETS = frozenset({"china", "hongkong", "america"})
_SCANNER_TICKER = re.compile(r"^[A-Za-z0-9_:.\-]{1,64}$")
_MAX_SCANNER_TICKERS = 80
_SCANNER_HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    # 固定浏览器 UA/Referer，避免服务端请求被 TV 的反爬策略区别对待。
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.tradingview.com/",
    "Origin": "https://www.tradingview.com",
}


def _scanner_proxies() -> Optional[dict[str, str]]:
    """按仓库既有的代理优先级返回 requests 的代理配置。"""
    if os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY"):
        # requests 默认读取环境变量，显式返回 None 让优先级保持在环境变量。
        return None
    proxy = load_proxy_config()
    proxies = {scheme: proxy[scheme] for scheme in ("http", "https") if proxy.get(scheme)}
    return proxies or None


def _fetch_symbol_logos(market: str, body: dict) -> list[dict]:
    """代理 TradingView 扫描接口，只返回 `{s, d}` 行。"""
    if market not in _SCANNER_MARKETS:
        raise _RequestError(f"market must be one of {sorted(_SCANNER_MARKETS)}")
    symbols = body.get("symbols")
    tickers = symbols.get("tickers") if isinstance(symbols, dict) else None
    if not isinstance(tickers, list) or not tickers:
        raise _RequestError("symbols.tickers must be a non-empty array")
    if len(tickers) > _MAX_SCANNER_TICKERS:
        raise _RequestError(f"at most {_MAX_SCANNER_TICKERS} tickers per request")
    cleaned: list[str] = []
    for ticker in tickers:
        if not isinstance(ticker, str) or not _SCANNER_TICKER.fullmatch(ticker.strip()):
            raise _RequestError(f"invalid ticker: {ticker!r}")
        cleaned.append(ticker.strip())

    try:
        response = requests.post(
            f"https://scanner.tradingview.com/{market}/scan",
            json={"symbols": {"tickers": cleaned}, "columns": ["logoid"]},
            headers=_SCANNER_HEADERS,
            proxies=_scanner_proxies(),
            timeout=10,
        )
    except requests.RequestException as exc:
        raise _UpstreamError(f"TradingView scanner request failed: {exc}") from exc
    if response.status_code == 429:
        raise _UpstreamError("TradingView scanner rate limit exceeded")
    if response.status_code != 200:
        raise _UpstreamError(f"TradingView scanner returned {response.status_code}")
    try:
        payload = response.json()
    except ValueError as exc:
        raise _UpstreamError("TradingView scanner returned invalid JSON") from exc
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise _UpstreamError("TradingView scanner response is missing data")
    return [
        row
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("s"), str) and isinstance(row.get("d"), list)
    ]


@router.post("/api/v2/market-data/symbol-logos/{market}", response_model=None)
def fetch_symbol_logos(market: str, request: dict = Body(...)) -> dict | JSONResponse:
    """浏览器品牌图标查询的同源代理；服务端请求 TV，避免浏览器 CORS。"""
    try:
        return _success(_fetch_symbol_logos(market, request))
    except _RequestError as exc:
        return _failure(400, exc.code, str(exc))
    except _UpstreamError as exc:
        return _failure(502, exc.code, str(exc))
