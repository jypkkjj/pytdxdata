"""pytdxdata 1.0.0 轻量级 RPC 客户端（纯标准库，兼容 Python 3.8.5+）。

特点：
- **零第三方依赖**：仅依赖 Python 标准库（socket / json / struct / base64），可直接复制到 Python 3.8.5 环境单独使用。
- **简洁调用**：接口签名与 `pytdxdata.TdxData` 对齐，支持位置/关键字参数、字符串或枚举周期。
- **全接口覆盖**：涵盖 `TdxData` 全部 35 个统一方法、`tdx_ddb` 本地库表读取（`ddb_get_universe`、`ddb_get_bars`）、Parquet/Arrow 远程导出、DataFrame 列计划、字段字典与 `raw` 41 命令直通。
- **结果双访问**：返回值中的对象同时支持属性访问（`bar.close`）与字典访问（`bar["close"]`），可直接传给 `pandas.DataFrame(bars)`。

用法示例::

    from rpc_client import RpcClient
    # 若将本文件重命名为 RpcClient.py，也支持直接: import RpcClient; tdx = RpcClient(...)

    tdx = RpcClient("192.168.50.184", "10088")
    bars = tdx.get_bars("sh600000", period="day", count=10)
    print(bars[-1].close, bars[-1]["trading_date"])

    quotes = tdx.get_quotes(["sh600000", "sz000001", "hk00700"])
    tdx.to_parquet(quotes, "quotes.parquet")  # 服务端 Rust 生成，写到客户端本地文件

    # 底层 41 命令直通
    raw_quotes = tdx.raw.get_security_quotes(stocks=[(1, "600000")])
"""
from __future__ import annotations

import base64
import json
import os
import socket
import struct
import sys
import threading
import types
from collections.abc import Sequence
from datetime import date, datetime
from enum import IntEnum
from typing import Any

_HEADER_STRUCT = struct.Struct(">I")
_MAX_FRAME_BYTES = 128 * 1024 * 1024

__all__ = [
    "Adjust",
    "ExMarket",
    "KlinePeriod",
    "Market",
    "RpcClient",
    "RpcConnectionError",
    "RpcError",
    "RpcRecord",
    "RpcRemoteError",
]


class Market(IntEnum):
    SZ = 0
    SH = 1
    BJ = 2


class KlinePeriod(IntEnum):
    MIN_5 = 0
    MIN_15 = 1
    MIN_30 = 2
    MIN_60 = 3
    DAY = 4
    WEEK = 5
    MONTH = 6
    MIN_1 = 7
    MIN_3 = 8
    YEAR = 9
    SEASON = 10
    YEAR_ALT = 11


class Adjust(IntEnum):
    NONE = 0
    QFQ = 1
    HFQ = 2


class ExMarket(IntEnum):
    TEMP_STOCK = 1
    ZZ_FUTURES_OPTION = 4
    DL_FUTURES_OPTION = 5
    SH_FUTURES_OPTION = 6
    CFFEX_OPTION = 7
    SH_STOCK_OPTION = 8
    SZ_STOCK_OPTION = 9
    BASIC_FX = 10
    CROSS_FX = 11
    INTL_INDEX = 12
    COMEX_FUTURES = 16
    NYMEX_FUTURES = 17
    CBOT_FUTURES = 18
    HK_FINANCIAL_FUTURES = 23
    HK_FINANCIAL_OPTIONS = 24
    HK_STOCK_FUTURES = 25
    HK_STOCK_OPTIONS = 26
    HK_INDEX = 27
    ZZ_FUTURES = 28
    DL_FUTURES = 29
    SH_FUTURES = 30
    HK_MAIN_BOARD = 31
    OPEN_END_FUND = 33
    MONETARY_FUND = 34
    MACRO_INDICATOR = 38
    FUTURES_INDEX = 42
    B_TO_H = 43
    NEEQ = 44
    SH_GOLD = 46
    CFFEX_FUTURES = 47
    HK_GEM = 48
    HK_FUND = 49
    SUNSHINE_PRIVATE_FUND = 56
    MAIN_FUTURES_CONTRACT = 60
    CSI_INDEX = 62
    GZ_ARBITRAGE_FUTURES = 65
    GZ_FUTURES = 66
    GZ_OPTIONS = 67
    EXTENDED_SECTOR_INDEX = 70
    HK_STOCK_GGT = 71
    GE_STOCK = 73
    US_STOCK = 74
    SG_STOCK = 78
    HK_DARK_POOL = 98
    CODE_MIRROR = 100
    SZSE_INDEX = 102


class RpcError(Exception):
    """RPC 基础异常。"""


class RpcConnectionError(RpcError, ConnectionError):
    """RPC 网络连接或超时异常。"""


class RpcRemoteError(RpcError):
    """RPC 服务端返回的业务/协议异常。"""

    def __init__(self, error_type: str, message: str) -> None:
        self.error_type = error_type
        self.message = message
        super().__init__(f"{error_type}: {message}")


class RpcRecord(dict):
    """同时支持点号属性（`rec.close`）与字典下标（`rec["close"]`）的数据记录。"""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            ) from exc

    def __setattr__(self, name: str, value: Any) -> None:
        self[name] = value

    def __delattr__(self, name: str) -> None:
        try:
            del self[name]
        except KeyError as exc:
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            ) from exc


def _encode_arg(obj: Any) -> Any:
    if obj is None or isinstance(obj, (bool, str, int, float)):
        if isinstance(obj, IntEnum):
            return int(obj)
        return obj
    if isinstance(obj, (bytes, bytearray)):
        return {
            "__tdx_type__": "bytes",
            "b64": base64.b64encode(bytes(obj)).decode("ascii"),
        }
    if isinstance(obj, datetime):
        return {"__tdx_type__": "datetime", "value": obj.isoformat()}
    if isinstance(obj, date):
        return {"__tdx_type__": "date", "value": obj.isoformat()}
    if isinstance(obj, (list, tuple)):
        return [_encode_arg(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _encode_arg(v) for k, v in obj.items()}
    raise TypeError(f"不支持的 RPC 参数类型: {type(obj).__name__}")


def _parse_iso_datetime(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.fromisoformat(value)


def _decode_result(obj: Any, wrap_dict: bool = True) -> Any:
    if isinstance(obj, list):
        return [_decode_result(x, wrap_dict=wrap_dict) for x in obj]
    if isinstance(obj, dict):
        tag = obj.get("__tdx_type__")
        if tag == "bytes" and "b64" in obj:
            return base64.b64decode(obj["b64"])
        if tag == "datetime" and "value" in obj:
            return _parse_iso_datetime(obj["value"])
        if tag == "date" and "value" in obj:
            return date.fromisoformat(obj["value"])
        decoded = {k: _decode_result(v, wrap_dict=wrap_dict) for k, v in obj.items()}
        return RpcRecord(decoded) if wrap_dict else decoded
    return obj


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise RpcConnectionError("服务端关闭了连接")
        buf.extend(chunk)
    return bytes(buf)


def _write_bytes_to_path(content: bytes, path: Any) -> str:
    target = os.fspath(path)
    parent = os.path.dirname(target)
    if parent and not os.path.exists(parent):
        os.makedirs(parent, exist_ok=True)
    with open(target, "wb") as fp:
        fp.write(content)
    return target


class _RawProxy:
    """`tdx.raw.<method>(**kwargs)` 代理：直通服务端 41 个底层协议命令。"""

    def __init__(self, client: RpcClient) -> None:
        self._client = client

    def commands(self) -> RpcRecord:
        return self._client.raw_commands()

    def __getattr__(self, method: str) -> Any:
        def _caller(**kwargs: Any) -> Any:
            return self._client.raw_call(method, **kwargs)

        _caller.__name__ = method
        return _caller


class RpcClient:
    """pytdxdata RPC 客户端（线程安全、自动重连、兼容 Python 3.8.5+）。"""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int | str = 10088,
        timeout: float = 60.0,
    ) -> None:
        self.host = str(host)
        self.port = int(port)
        self.timeout = float(timeout)
        self._sock: socket.socket | None = None
        self._req_id = 0
        self._lock = threading.Lock()
        self.raw = _RawProxy(self)

    def _connect(self) -> socket.socket:
        if self._sock is None:
            try:
                sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                self._sock = sock
            except OSError as exc:
                raise RpcConnectionError(
                    f"无法连接 RPC 服务端 {self.host}:{self.port}: {exc}"
                ) from exc
        return self._sock

    def close(self) -> None:
        with self._lock:
            self._close_unlocked()

    def _close_unlocked(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def __enter__(self) -> RpcClient:  # noqa: PYI034
        with self._lock:
            self._connect()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self._close_unlocked()

    def call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """通用同步 RPC 调用入口。"""
        with self._lock:
            self._req_id += 1
            req_id = self._req_id
            payload = json.dumps(
                {
                    "id": req_id,
                    "method": method,
                    "args": [_encode_arg(a) for a in args],
                    "kwargs": {k: _encode_arg(v) for k, v in kwargs.items()},
                },
                ensure_ascii=False,
            ).encode("utf-8")
            frame = _HEADER_STRUCT.pack(len(payload)) + payload

            last_exc: Exception | None = None
            for attempt in range(2):
                sock = self._connect()
                try:
                    sock.sendall(frame)
                    header = _recv_exact(sock, _HEADER_STRUCT.size)
                    (resp_size,) = _HEADER_STRUCT.unpack(header)
                    if resp_size == 0 or resp_size > _MAX_FRAME_BYTES:
                        raise RpcConnectionError(f"响应帧长度异常: {resp_size}")
                    raw_resp = _recv_exact(sock, resp_size)
                    break
                except (OSError, RpcConnectionError) as exc:
                    self._close_unlocked()
                    last_exc = exc
                    if attempt == 0:
                        continue
                    raise RpcConnectionError(
                        f"RPC 请求失败 ({self.host}:{self.port} {method}): {last_exc}"
                    ) from exc

        resp = json.loads(raw_resp.decode("utf-8"))
        if not resp.get("ok"):
            err = resp.get("error") or {}
            raise RpcRemoteError(err.get("type", "Error"), err.get("message", "unknown error"))
        return _decode_result(resp.get("result"))

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            )

        def _dynamic(*args: Any, **kwargs: Any) -> Any:
            return self.call(name, *args, **kwargs)

        _dynamic.__name__ = name
        return _dynamic

    # ------------------------------------------------------------------ #
    # 健康检查与元信息
    # ------------------------------------------------------------------ #

    def ping(self) -> RpcRecord:
        return self.call("ping")

    def health(self) -> RpcRecord:
        return self.call("health")

    def methods(self) -> list[str]:
        return self.call("methods")

    def native_info(self) -> RpcRecord:
        return self.call("native_info")

    def field_dictionary(
        self, name: str | None = None, section: str = "all"
    ) -> RpcRecord:
        return self.call("field_dictionary", name=name, section=section)

    # ------------------------------------------------------------------ #
    # TdxData 全部 35 个公开方法
    # ------------------------------------------------------------------ #

    def get_universe(
        self, market: str | None = None, full_names: bool = True
    ) -> list[RpcRecord]:
        return self.call("get_universe", market=market, full_names=full_names)

    def ddb_get_universe(
        self,
        market: str | Sequence[str] | None = None,
        data_types: str | Sequence[str] | None = None,
        symbols: str | Sequence[str] | None = None,
    ) -> list[RpcRecord]:
        """从 DolphinDB 读取已保存标的清单（``market`` 支持 ``sh/sz/hk`` 与 ``stock/index/etf``）。"""
        return self.call(
            "ddb_get_universe",
            market,
            data_types=data_types,
            symbols=symbols,
        )

    def sync_decimal_points(self, markets: Sequence[str] = ("sh", "sz")) -> RpcRecord:
        return self.call("sync_decimal_points", list(markets))

    def decimal_point_status(self) -> RpcRecord:
        return self.call("decimal_point_status")

    def get_quotes(
        self,
        symbols: str | Sequence[str],
        fields: Sequence[int] | None = None,
        concurrency: int | None = None,
        pipeline: bool = True,
    ) -> list[RpcRecord]:
        return self.call(
            "get_quotes",
            symbols,
            fields=list(fields) if fields is not None else None,
            concurrency=concurrency,
            pipeline=pipeline,
        )

    def get_snapshot(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_snapshot", symbols)

    def get_auction(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_auction", symbols)

    def get_capital_flow(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_capital_flow", symbols)

    def get_bars(
        self,
        symbols: str | Sequence[str],
        period: int | str = KlinePeriod.DAY,
        start: int = 0,
        count: int = 800,
        adjust: int | str | None = None,
        start_date: Any = None,
        end_date: Any = None,
        concurrency: int = 6,
        pipeline: int | None = None,
    ) -> list[RpcRecord]:
        return self.call(
            "get_bars",
            symbols,
            period=period,
            start=start,
            count=count,
            adjust=adjust,
            start_date=start_date,
            end_date=end_date,
            concurrency=concurrency,
            pipeline=pipeline,
        )

    def ddb_get_bars(
        self,
        symbols: str | Sequence[str],
        period: int | str = KlinePeriod.DAY,
        start: int = 0,
        count: int | None = None,
        adjust: int | str = Adjust.NONE,
        start_date: Any = None,
        end_date: Any = None,
        fq_mode: str = "tdx",
        round_digits: int | None = None,
        normalize_vol: bool = False,
    ) -> list[RpcRecord]:
        """从服务端连接的 DolphinDB 读取本地 K线并按需计算前/后复权（封装 ``tdx_ddb.get_bars``）。"""
        return self.call(
            "ddb_get_bars",
            symbols,
            period=period,
            start=start,
            count=count,
            adjust=adjust,
            start_date=start_date,
            end_date=end_date,
            fq_mode=fq_mode,
            round_digits=round_digits,
            normalize_vol=normalize_vol,
        )

    def ddb_get_ticks(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
        normalize_vol: bool = False,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_ticks",
            symbols,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            normalize_vol=normalize_vol,
        )

    def ddb_get_auction(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_auction", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_minutes(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 2000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_minutes", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_capital_flow(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_capital_flow", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_daily_snapshot(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_daily_snapshot", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_finance_snapshot(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_finance_snapshot", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_financial_reports(
        self,
        symbols: str | Sequence[str] | None = None,
        report_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        parse_fields: bool = True,
        limit: int | None = 500,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_financial_reports",
            symbols,
            report_date=report_date,
            start_date=start_date,
            end_date=end_date,
            parse_fields=parse_fields,
            limit=limit,
        )

    def ddb_get_industry_history(
        self,
        symbols: str | Sequence[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_industry_history",
            symbols,
            trading_date=trading_date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

    def ddb_get_block_members(
        self,
        board: str | None = None,
        category: int | None = None,
        symbols: str | Sequence[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_block_members",
            board=board,
            category=category,
            symbols=symbols,
            trading_date=trading_date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

    def ddb_get_boards(
        self,
        kind: str | None = None,
        symbols: str | Sequence[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_boards",
            kind=kind,
            symbols=symbols,
            trading_date=trading_date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

    def ddb_get_index_members(
        self,
        index: str | None = None,
        symbols: str | Sequence[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_index_members",
            index=index,
            symbols=symbols,
            trading_date=trading_date,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )

    def ddb_get_unusual(
        self,
        symbols: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_unusual", symbols, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_get_index_trade_stats(
        self,
        indexes: str | Sequence[str] | None = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 2000,
    ) -> list[RpcRecord]:
        return self.call(
            "ddb_get_index_trade_stats", indexes, start_date=start_date, end_date=end_date, limit=limit
        )

    def ddb_sync(self, dataset: str, **params: Any) -> RpcRecord:
        """按需触发服务端将指定数据集落库到 DolphinDB。"""
        return self.call("ddb_sync", dataset, params=params)

    def get_indicators(
        self,
        symbols: str | Sequence[str],
        indicators: str | Sequence[str],
        period: int | str = KlinePeriod.DAY,
        count: int = 30,
        adjust: int | str | None = None,
        params: dict[str, Any] | None = None,
    ) -> list[RpcRecord]:
        return self.call(
            "get_indicators",
            symbols,
            indicators,
            period=period,
            count=count,
            adjust=adjust,
            params=params,
        )

    def get_ticks(
        self,
        symbols: str | Sequence[str],
        date: int | None = None,
        start: int = 0,
        count: int | None = None,
        concurrency: int = 6,
    ) -> list[RpcRecord]:
        return self.call(
            "get_ticks",
            symbols,
            date=date,
            start=start,
            count=count,
            concurrency=concurrency,
        )

    def get_minutes(
        self,
        symbols: str | Sequence[str],
        date: int | None = None,
        sampling: bool = False,
        concurrency: int = 6,
    ) -> list[RpcRecord]:
        return self.call(
            "get_minutes",
            symbols,
            date=date,
            sampling=sampling,
            concurrency=concurrency,
        )

    def get_xdxr(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_xdxr", symbols)

    def get_finance(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_finance", symbols)

    def get_price_limits(
        self,
        symbol: str,
        name: str | None = None,
        pre_close: float | None = None,
        listed_days: int = 9999,
    ) -> tuple[float | None, float | None]:
        res = self.call(
            "get_price_limits",
            symbol,
            name=name,
            pre_close=pre_close,
            listed_days=listed_days,
        )
        return (res[0], res[1])

    def get_f10(
        self,
        symbol: str,
        section: str | None = None,
        offset: int = 0,
        length: int = 65535,
    ) -> Any:
        return self.call("get_f10", symbol, section, offset=offset, length=length)

    def get_market_stat(self) -> RpcRecord:
        return self.call("get_market_stat")

    def get_unusual(
        self, market: str = "all", start: int = 0, count: int = 600
    ) -> list[RpcRecord]:
        return self.call("get_unusual", market=market, start=start, count=count)

    def get_server_info(self) -> RpcRecord:
        return self.call("get_server_info")

    def get_kline_offset(self, offset: int = 0, count: int = 1) -> tuple[int, int]:
        res = self.call("get_kline_offset", offset=offset, count=count)
        return (int(res[0]), int(res[1]))

    def get_boards(self, kind: str = "all", count: int = 10000) -> list[RpcRecord]:
        return self.call("get_boards", kind=kind, count=count)

    def get_board_members(
        self,
        board: str,
        count: int = 100000,
        sort_type: int = 0,
        fields: Sequence[int] | None = None,
    ) -> list[RpcRecord]:
        return self.call(
            "get_board_members",
            board,
            count=count,
            sort_type=sort_type,
            fields=list(fields) if fields is not None else None,
        )

    def get_board_of(self, symbols: str | Sequence[str]) -> list[RpcRecord]:
        return self.call("get_board_of", symbols)

    def get_board_summary(self, board: str) -> RpcRecord:
        return self.call("get_board_summary", board)

    def get_board_ranking(
        self, kind: str = "industry", top_n: int = 20
    ) -> list[RpcRecord]:
        return self.call("get_board_ranking", kind=kind, top_n=top_n)

    def get_board_change_ranking(
        self, kind: str = "industry", days: int = 20, top_n: int = 20
    ) -> list[RpcRecord]:
        return self.call("get_board_change_ranking", kind=kind, days=days, top_n=top_n)

    def get_index_members(
        self,
        index: str,
        count: int = 100000,
        fields: Sequence[int] | None = None,
    ) -> list[RpcRecord]:
        return self.call(
            "get_index_members",
            index,
            count=count,
            fields=list(fields) if fields is not None else None,
        )

    def get_index_trade_stats(
        self,
        index: str,
        date: int | None = None,
        concurrency: int = 24,
        batch_size: int = 50,
        members: Sequence[str] | None = None,
        skip_errors: bool = True,
        cumulative: bool = False,
    ) -> RpcRecord:
        return self.call(
            "get_index_trade_stats",
            index,
            date=date,
            concurrency=concurrency,
            batch_size=batch_size,
            members=list(members) if members is not None else None,
            skip_errors=skip_errors,
            cumulative=cumulative,
        )

    def get_index_trade_stats_multi(
        self,
        index: str,
        dates: Sequence[int | None],
        concurrency: int = 24,
        batch_size: int = 50,
        skip_errors: bool = True,
        cumulative: bool = False,
    ) -> list[RpcRecord]:
        return self.call(
            "get_index_trade_stats_multi",
            index,
            list(dates),
            concurrency=concurrency,
            batch_size=batch_size,
            skip_errors=skip_errors,
            cumulative=cumulative,
        )

    def get_file(self, name: str) -> bytes:
        return self.call("get_file", name)

    def get_block_parsed(self, filename: str) -> list[RpcRecord]:
        return self.call("get_block_parsed", filename)

    def get_industry_map(self) -> RpcRecord:
        return self.call("get_industry_map")

    def get_financial_file_infos(self) -> list[RpcRecord]:
        return self.call("get_financial_file_infos")

    def get_financial_records_parsed(self, filename: str) -> list[RpcRecord]:
        return self.call("get_financial_records_parsed", filename)

    # ------------------------------------------------------------------ #
    # 1.0 导出与 DataFrame 转换
    # ------------------------------------------------------------------ #

    def to_parquet(
        self, data: Any, path: Any = None, model: str | None = None
    ) -> str | bytes:
        """将数据导出为 Parquet（`path` 给定则写到客户端本地并返回路径，否则返回 bytes）。"""
        blob = self.call("to_parquet_bytes", data, model=model)
        if path is not None:
            return _write_bytes_to_path(blob, path)
        return blob

    def to_arrow(self, data: Any, model: str | None = None) -> bytes:
        """将数据转换为 Arrow IPC 流字节（在服务端转换，无需客户端安装 pyarrow）。"""
        return self.call("to_arrow_bytes", data, model=model)

    def export_quotes_parquet(
        self,
        symbols: str | Sequence[str],
        path: Any = None,
        fields: Sequence[int] | None = None,
    ) -> str | bytes:
        blob = self.call(
            "export_quotes_parquet",
            symbols,
            fields=list(fields) if fields is not None else None,
        )
        if path is not None:
            return _write_bytes_to_path(blob, path)
        return blob

    def export_kline_parquet(
        self,
        symbols: str | Sequence[str],
        path: Any = None,
        period: int | str = KlinePeriod.DAY,
        count: int = 30,
        adjust: int | str | None = None,
    ) -> str | bytes:
        blob = self.call(
            "export_kline_parquet",
            symbols,
            period=period,
            count=count,
            adjust=adjust,
        )
        if path is not None:
            return _write_bytes_to_path(blob, path)
        return blob

    def export_quotes_arrow(
        self, symbols: str | Sequence[str], path: Any = None
    ) -> str | bytes:
        blob = self.call("export_quotes_arrow", symbols)
        if path is not None:
            return _write_bytes_to_path(blob, path)
        return blob

    def export_kline_arrow(
        self,
        symbols: str | Sequence[str],
        path: Any = None,
        period: int | str = KlinePeriod.DAY,
        count: int = 30,
        adjust: int | str | None = None,
    ) -> str | bytes:
        blob = self.call(
            "export_kline_arrow",
            symbols,
            period=period,
            count=count,
            adjust=adjust,
        )
        if path is not None:
            return _write_bytes_to_path(blob, path)
        return blob

    def frames_kline(
        self,
        symbols: str | Sequence[str],
        period: int | str = KlinePeriod.DAY,
        count: int = 30,
        adjust: int | str | None = None,
        backend: str = "polars",
    ) -> RpcRecord:
        return self.call(
            "frames_kline",
            symbols,
            period=period,
            count=count,
            adjust=adjust,
            backend=backend,
        )

    def to_frame_dicts(
        self, data: Any, backend: str = "polars", model: str | None = None
    ) -> RpcRecord:
        return self.call("to_frame_dicts", data, backend=backend, model=model)

    # ------------------------------------------------------------------ #
    # raw 41 命令直通
    # ------------------------------------------------------------------ #

    def raw_commands(self) -> RpcRecord:
        return self.call("raw_commands")

    def raw_call(self, method: str, **kwargs: Any) -> Any:
        host = kwargs.pop("_host", None)
        port = kwargs.pop("_port", None)
        ex_handshake = kwargs.pop("_ex_handshake", None)
        timeout = kwargs.pop("_timeout", 5.0)
        return self.call(
            "raw_call",
            method,
            kwargs=kwargs,
            host=host,
            port=port,
            ex_handshake=ex_handshake,
            timeout=timeout,
        )


class _CallableModule(types.ModuleType):
    """允许直接 `import RpcClient; tdx = RpcClient(host, port)` 的模块包装。"""

    def __call__(
        self,
        host: str = "127.0.0.1",
        port: int | str = 10088,
        timeout: float = 60.0,
    ) -> RpcClient:
        return RpcClient(host=host, port=port, timeout=timeout)


_mod = sys.modules.get(__name__)
if isinstance(_mod, types.ModuleType) and __name__ != "__main__":
    _mod.__class__ = _CallableModule
