import baostock as bs
import pandas as pd
from typing import Optional

# Baostock 不同 frequency 支持的历史行情字段不同，必须在查询前一次性选定，不能混用日线字段。
_DAILY_K_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg,isST"
_WEEKLY_MONTHLY_K_FIELDS = "date,code,open,high,low,close,volume,amount,adjustflag,turn,pctChg"
_MINUTE_K_FIELDS = "date,time,code,open,high,low,close,volume,amount,adjustflag"
_K_FIELDS_BY_FREQUENCY = {
    "d": _DAILY_K_FIELDS,
    "w": _WEEKLY_MONTHLY_K_FIELDS,
    "m": _WEEKLY_MONTHLY_K_FIELDS,
    "5": _MINUTE_K_FIELDS,
    "15": _MINUTE_K_FIELDS,
    "30": _MINUTE_K_FIELDS,
    "60": _MINUTE_K_FIELDS,
}


def _default_k_fields(frequency: str) -> str:
    """按周期返回 Baostock 支持的默认字段集；未知周期直接报错，不回退到日线字段。"""
    try:
        return _K_FIELDS_BY_FREQUENCY[frequency]
    except KeyError:
        raise ValueError(f"unsupported baostock k-data frequency: {frequency!r}") from None


def get_stock_k_data(
    stock_code: str,
    start_date: str,
    end_date: str,
    frequency: str = "d",
    adjustflag: str = "3",
    fields: Optional[str] = None
) -> dict:
    """
    获取股票历史K线数据

    Args:
        stock_code: 股票代码，如 "sh.600000"
        start_date: 开始日期，格式 "2024-07-01"
        end_date: 结束日期，格式 "2024-12-31"
        frequency: 数据频率，d=日 k线, w=周, m=月, 5=5分钟, 15=15分钟, 30=30分钟, 60=60分钟
        adjustflag: 复权类型，1=后复权, 2=前复权, 3=不复权
        fields: 查询字段，留空时按 frequency 选择 Baostock 支持的字段集

    Returns:
        dict: 包含股票数据的字典
    """
    if fields is None:
        fields = _default_k_fields(frequency)

    # 登陆系统
    lg = bs.login()
    if lg.error_code != '0':
        return {
            "success": False,
            "error_code": lg.error_code,
            "error_msg": lg.error_msg
        }

    try:
        # 查询数据
        rs = bs.query_history_k_data_plus(
            stock_code,
            fields,
            start_date=start_date,
            end_date=end_date,
            frequency=frequency,
            adjustflag=adjustflag
        )

        if rs is None:
            return {
                "success": False,
                "error_code": "-1",
                "error_msg": "baostock返回空数据，可能是网络问题或股票代码不存在"
            }

        if rs.error_code != '0':
            return {
                "success": False,
                "error_code": rs.error_code,
                "error_msg": rs.error_msg
            }

        # 获取数据
        data_list = []
        while rs.error_code == '0' and rs.next():
            data_list.append(rs.get_row_data())

        # 转换为DataFrame再转为字典列表
        df = pd.DataFrame(data_list, columns=rs.fields)

        return {
            "success": True,
            "stock_code": stock_code,
            "start_date": start_date,
            "end_date": end_date,
            "data_count": len(data_list),
            "data": df.to_dict(orient='records')
        }

    finally:
        # 登出系统
        bs.logout()


def query_all_stock(date: str = None) -> dict:
    """
    获取所有股票列表

    Args:
        date: 查询日期，格式 "2024-07-01"，默认为空

    Returns:
        dict: 包含股票列表的字典
    """
    lg = bs.login()
    if lg.error_code != '0':
        return {
            "success": False,
            "error_code": lg.error_code,
            "error_msg": lg.error_msg
        }

    try:
        rs = bs.query_all_stock(day=date)

        if rs is None:
            return {
                "success": False,
                "error_code": "-1",
                "error_msg": "baostock返回空数据，可能是网络问题"
            }

        if rs.error_code != '0':
            return {
                "success": False,
                "error_code": rs.error_code,
                "error_msg": rs.error_msg
            }

        data_list = []
        while rs.error_code == '0' and rs.next():
            data_list.append(rs.get_row_data())

        df = pd.DataFrame(data_list, columns=rs.fields)

        return {
            "success": True,
            "date": date,
            "data_count": len(data_list),
            "data": df.to_dict(orient='records')
        }

    finally:
        bs.logout()
