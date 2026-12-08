"""pytdxdata 1.0.0 长驻 RPC 服务端（纯 asyncio TCP + 长度前缀 JSON 帧，零三方依赖）。

覆盖 pytdxdata 1.0.0 全部对外接口：
- `TdxData` 全部 35 个统一聚合方法
- `tdx_ddb.get_universe` / `tdx_ddb.get_bars`（`ddb_get_universe`、`ddb_get_bars`：从 DolphinDB 读取本地标的清单、K线并计算前/后复权）
- `pytdxdata._native` & `pytdxdata.fields`（Rust 扩展状态与 142 字段字典）
- `pytdxdata.frames`（Polars / Pandas 列计划转换）
- `pytdxdata.raw.TdxSession`（41 个底层协议 Cmd 1:1 直通）
- Parquet / Arrow 字节流远程导出（报价 Parquet 走 Rust 原生写出，无需 pyarrow）

运行：
    uv run python examples/rpc_server.py --host 0.0.0.0 --port 10088

配合 `examples/rpc_client.py`（兼容 Python 3.8.5+，零三方依赖）使用。
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import inspect
import json
import logging
import math
import signal
import struct
import sys
import tempfile
import time
from dataclasses import asdict, is_dataclass
from datetime import date, datetime
from enum import IntEnum
from pathlib import Path
from typing import Any, Self

from pytdxdata import TdxData, __version__, raw
from pytdxdata._native import (
    HAS_NATIVE,
    build_info,
    field_dictionary,
    parquet_schema_version,
)
from pytdxdata._native import to_parquet as native_to_parquet
from pytdxdata.config import get_ex_handshakes, get_ex_hosts, get_mac_hosts, get_standard_hosts
from pytdxdata.frames import BACKENDS, to_frame
from pytdxdata.models import (
    Adjust,
    IndexTradeStats,
    KlinePeriod,
    Market,
    MinuteBar,
    SecurityBar,
    SecurityQuote,
    XdxrRecord,
)
from pytdxdata.pool.connection import TdxConnection
from pytdxdata.pool.ex_connection import ExTdxConnection

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import pandas as pd

from tdx_ddb import (
    DdbConfig,
    async_save_auction,
    async_save_block_members,
    async_save_boards,
    async_save_capital_flow,
    async_save_daily_snapshot,
    async_save_finance_snapshot,
    async_save_financial_reports,
    async_save_history_bar,
    async_save_index_members,
    async_save_index_trade_stats,
    async_save_industry_history,
    async_save_minutes,
    async_save_ticks,
    async_save_universe,
    async_save_unusual,
    async_save_xdxr,
)
from tdx_ddb import get_auction as ddb_get_auction
from tdx_ddb import get_bars as ddb_get_bars
from tdx_ddb import get_block_members as ddb_get_block_members
from tdx_ddb import get_boards as ddb_get_boards
from tdx_ddb import get_capital_flow as ddb_get_capital_flow
from tdx_ddb import get_daily_snapshot as ddb_get_daily_snapshot
from tdx_ddb import get_finance_snapshot as ddb_get_finance_snapshot
from tdx_ddb import get_financial_reports as ddb_get_financial_reports
from tdx_ddb import get_index_members as ddb_get_index_members
from tdx_ddb import get_index_trade_stats as ddb_get_index_trade_stats
from tdx_ddb import get_industry_history as ddb_get_industry_history
from tdx_ddb import get_minutes as ddb_get_minutes
from tdx_ddb import get_ticks as ddb_get_ticks
from tdx_ddb import get_universe as ddb_get_universe
from tdx_ddb import get_unusual as ddb_get_unusual
from tdx_ddb.config import parse_period as parse_ddb_period

log = logging.getLogger("pytdxdata.rpc_server")

_HEADER_STRUCT = struct.Struct(">I")
_MAX_FRAME_BYTES = 128 * 1024 * 1024

_PERIODS: dict[str, KlinePeriod] = {
    "min1": KlinePeriod.MIN_1,
    "min3": KlinePeriod.MIN_3,
    "min5": KlinePeriod.MIN_5,
    "min15": KlinePeriod.MIN_15,
    "min30": KlinePeriod.MIN_30,
    "min60": KlinePeriod.MIN_60,
    "day": KlinePeriod.DAY,
    "week": KlinePeriod.WEEK,
    "month": KlinePeriod.MONTH,
    "season": KlinePeriod.SEASON,
    "year": KlinePeriod.YEAR,
    "year_alt": KlinePeriod.YEAR_ALT,
}
_ADJUSTS: dict[str, Adjust] = {
    "none": Adjust.NONE,
    "qfq": Adjust.QFQ,
    "hfq": Adjust.HFQ,
}


def _parse_period(value: Any) -> KlinePeriod:
    if isinstance(value, KlinePeriod):
        return value
    if isinstance(value, str):
        key = value.strip().lower()
        if key in _PERIODS:
            return _PERIODS[key]
        if key.isdigit():
            return KlinePeriod(int(key))
        raise ValueError(f"未知 period={value!r}，可选：{sorted(_PERIODS)}")
    return KlinePeriod(int(value))


def _parse_ddb_period(value: Any) -> KlinePeriod:
    if isinstance(value, str) and value.strip().lower() in _PERIODS:
        return _PERIODS[value.strip().lower()]
    _, kp = parse_ddb_period(value)
    return kp


def _serialize_ddb_frame(df: Any) -> list[dict[str, Any]]:
    if df is None or df.empty:
        return []
    rows: list[dict[str, Any]] = []
    for rec in df.to_dict(orient="records"):
        item: dict[str, Any] = {}
        for k, v in rec.items():
            if isinstance(v, (list, dict)):
                item[k] = v
            elif v is None or pd.isna(v):
                item[k] = None
            elif hasattr(v, "strftime"):
                fmt = "%Y-%m-%d" if k in ("trading_date", "report_date", "date") else "%Y-%m-%d %H:%M:%S"
                item[k] = v.strftime(fmt)
            else:
                val = v.item() if hasattr(v, "item") else v
                if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
                    val = None
                item[k] = val
        rows.append(item)
    return rows


def _parse_adjust(value: Any) -> Adjust | None:
    if value is None:
        return None
    if isinstance(value, Adjust):
        return value
    if isinstance(value, str):
        key = value.strip().lower()
        if key in _ADJUSTS:
            return _ADJUSTS[key]
        if key.isdigit():
            return Adjust(int(key))
        raise ValueError(f"未知 adjust={value!r}，可选：{sorted(_ADJUSTS)}")
    return Adjust(int(value))


def _parse_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.fromisoformat(value.isoformat())
    if isinstance(value, int):
        value = str(value)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        if s.isdigit() and len(s) == 8:
            s = f"{s[:4]}-{s[4:6]}-{s[6:8]}"
        return datetime.fromisoformat(s)
    raise ValueError(f"无法解析日期时间: {value!r}")


def _encode_value(obj: Any, *, _seen_stats_cum: bool = False) -> Any:
    """将 pytdxdata 模型/基础类型编码为可 JSON 序列化的结构。"""
    if obj is None or isinstance(obj, (bool, str, int)):
        if isinstance(obj, IntEnum):
            return int(obj)
        return obj
    if isinstance(obj, float):
        return None if math.isnan(obj) or math.isinf(obj) else obj
    if isinstance(obj, (bytes, bytearray)):
        return {
            "__tdx_type__": "bytes",
            "b64": base64.b64encode(bytes(obj)).decode("ascii"),
        }
    if type(obj).__name__ == "NaTType":
        return None
    if hasattr(obj, "item") and type(obj).__module__.startswith("numpy"):
        return _encode_value(obj.item())
    if isinstance(obj, datetime):
        return {"__tdx_type__": "datetime", "value": obj.isoformat()}
    if isinstance(obj, date):
        return {"__tdx_type__": "date", "value": obj.isoformat()}
    if isinstance(obj, SecurityBar):
        d = asdict(obj)
        d["datetime"] = obj.datetime.isoformat(sep=" ")
        d["trading_date"] = obj.trading_date
        return _encode_value(d)
    if isinstance(obj, MinuteBar):
        d = asdict(obj)
        if obj.date:
            d["datetime"] = obj.datetime.isoformat(sep=" ")
            d["trading_date"] = obj.trading_date
        return _encode_value(d)
    if isinstance(obj, XdxrRecord):
        d = asdict(obj)
        d["date"] = obj.date
        return _encode_value(d)
    if isinstance(obj, IndexTradeStats):
        d = asdict(obj)
        d["trade_count_available"] = obj.trade_count_available
        if _seen_stats_cum:
            d["cumulative"] = [asdict(m) for m in obj.cumulative()]
        return _encode_value(d)
    if is_dataclass(obj) and not isinstance(obj, type):
        return _encode_value(asdict(obj))
    if isinstance(obj, (list, tuple)):
        return [_encode_value(x, _seen_stats_cum=_seen_stats_cum) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _encode_value(v) for k, v in obj.items()}
    if hasattr(type(obj), "__slots__"):
        return {
            name: _encode_value(getattr(obj, name))
            for name in type(obj).__slots__
            if hasattr(obj, name)
        }
    return obj


def _decode_value(obj: Any) -> Any:
    """解码客户端传来的特殊类型标记（bytes / datetime / date）。"""
    if isinstance(obj, list):
        return [_decode_value(x) for x in obj]
    if isinstance(obj, dict):
        tag = obj.get("__tdx_type__")
        if tag == "bytes" and "b64" in obj:
            return base64.b64decode(obj["b64"])
        if tag == "datetime" and "value" in obj:
            return datetime.fromisoformat(obj["value"])
        if tag == "date" and "value" in obj:
            return date.fromisoformat(obj["value"])
        return {k: _decode_value(v) for k, v in obj.items()}
    return obj


def _coerce_raw_kwargs(method: str, payload: dict[str, Any]) -> dict[str, Any]:
    kwargs = dict(payload)
    if "stocks" in kwargs and isinstance(kwargs["stocks"], list):
        kwargs["stocks"] = [(int(item[0]), str(item[1])) for item in kwargs["stocks"]]
    if "period" in kwargs and isinstance(kwargs["period"], (int, str)):
        kwargs["period"] = _parse_period(kwargs["period"])
    if (
        "category" in kwargs
        and method == "get_security_bars"
        and isinstance(kwargs["category"], (int, str))
    ):
        kwargs["category"] = _parse_period(kwargs["category"])
    if "adjust" in kwargs and kwargs["adjust"] is not None:
        kwargs["adjust"] = _parse_adjust(kwargs["adjust"])
    if "market" in kwargs and method in ("get_company_info_category", "get_company_info_content"):
        kwargs["market"] = Market(int(kwargs["market"]))
    return kwargs


async def _open_raw_session(
    channel: str,
    *,
    host: str | None = None,
    port: int | None = None,
    ex_handshake: str | None = None,
    timeout: float = 5.0,
) -> raw.TdxSession:
    if channel == "std":
        conn = TdxConnection(host or get_standard_hosts()[0], port=port or 7709, timeout=timeout)
        await conn.connect()
        return raw.TdxSession(conn, None, None)
    if channel == "mac":
        conn = TdxConnection(host or get_mac_hosts()[0], port=port or 7709, timeout=timeout)
        await conn.connect()
        return raw.TdxSession(None, conn, None)
    if channel == "ex":
        ex_h = host or get_ex_hosts()[0]
        hs = ex_handshake or get_ex_handshakes().get(ex_h, "login")
        conn = ExTdxConnection(ex_h, port=port or 7727, timeout=timeout, handshake=hs)
        await conn.connect()
        return raw.TdxSession(None, None, conn)
    raise ValueError(f"未知通道: {channel!r}")


class TdxRpcServer:
    """pytdxdata 长驻 RPC 服务端。"""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 10088,
        *,
        cache_dir: str | Path | None = "./tdx_cache",
        pool_min: int = 4,
        pool_max: int = 16,
        timeout: float = 5.0,
    ) -> None:
        self.host = host
        self.port = int(port)
        self._td = TdxData(
            cache_dir=Path(cache_dir) if cache_dir is not None else None,
            pool_min=pool_min,
            pool_max=pool_max,
            timeout=timeout,
        )
        self._server: asyncio.AbstractServer | None = None
        self._started_at = 0.0
        self._handlers = self._build_handlers()

    def _build_handlers(self) -> dict[str, Any]:
        return {
            # 健康与元信息
            "ping": self._rpc_health,
            "health": self._rpc_health,
            "methods": self._rpc_methods,
            "native_info": self._rpc_native_info,
            "field_dictionary": self._rpc_field_dictionary,
            # TdxData 全部 35 个公开方法
            "get_universe": self._rpc_get_universe,
            "ddb_get_universe": self._rpc_ddb_get_universe,
            "sync_decimal_points": self._rpc_sync_decimal_points,
            "decimal_point_status": self._rpc_decimal_point_status,
            "get_quotes": self._rpc_get_quotes,
            "get_snapshot": self._rpc_get_snapshot,
            "get_auction": self._rpc_get_auction,
            "get_capital_flow": self._rpc_get_capital_flow,
            "get_bars": self._rpc_get_bars,
            "ddb_get_bars": self._rpc_ddb_get_bars,
            "ddb_get_ticks": self._rpc_ddb_get_ticks,
            "ddb_get_auction": self._rpc_ddb_get_auction,
            "ddb_get_minutes": self._rpc_ddb_get_minutes,
            "ddb_get_capital_flow": self._rpc_ddb_get_capital_flow,
            "ddb_get_daily_snapshot": self._rpc_ddb_get_daily_snapshot,
            "ddb_get_finance_snapshot": self._rpc_ddb_get_finance_snapshot,
            "ddb_get_financial_reports": self._rpc_ddb_get_financial_reports,
            "ddb_get_industry_history": self._rpc_ddb_get_industry_history,
            "ddb_get_block_members": self._rpc_ddb_get_block_members,
            "ddb_get_boards": self._rpc_ddb_get_boards,
            "ddb_get_index_members": self._rpc_ddb_get_index_members,
            "ddb_get_unusual": self._rpc_ddb_get_unusual,
            "ddb_get_index_trade_stats": self._rpc_ddb_get_index_trade_stats,
            "ddb_sync": self._rpc_ddb_sync,
            "get_indicators": self._rpc_get_indicators,
            "get_ticks": self._rpc_get_ticks,
            "get_minutes": self._rpc_get_minutes,
            "get_xdxr": self._rpc_get_xdxr,
            "get_finance": self._rpc_get_finance,
            "get_price_limits": self._rpc_get_price_limits,
            "get_f10": self._rpc_get_f10,
            "get_market_stat": self._rpc_get_market_stat,
            "get_unusual": self._rpc_get_unusual,
            "get_server_info": self._rpc_get_server_info,
            "get_kline_offset": self._rpc_get_kline_offset,
            "get_boards": self._rpc_get_boards,
            "get_board_members": self._rpc_get_board_members,
            "get_board_of": self._rpc_get_board_of,
            "get_board_summary": self._rpc_get_board_summary,
            "get_board_ranking": self._rpc_get_board_ranking,
            "get_board_change_ranking": self._rpc_get_board_change_ranking,
            "get_index_members": self._rpc_get_index_members,
            "get_index_trade_stats": self._rpc_get_index_trade_stats,
            "get_index_trade_stats_multi": self._rpc_get_index_trade_stats_multi,
            "get_file": self._rpc_get_file,
            "get_block_parsed": self._rpc_get_block_parsed,
            "get_industry_map": self._rpc_get_industry_map,
            "get_financial_file_infos": self._rpc_get_financial_file_infos,
            "get_financial_records_parsed": self._rpc_get_financial_records_parsed,
            # 1.0 导出与 DataFrame 转换
            "to_parquet_bytes": self._rpc_to_parquet_bytes,
            "to_arrow_bytes": self._rpc_to_arrow_bytes,
            "export_quotes_parquet": self._rpc_export_quotes_parquet,
            "export_kline_parquet": self._rpc_export_kline_parquet,
            "export_quotes_arrow": self._rpc_export_quotes_arrow,
            "export_kline_arrow": self._rpc_export_kline_arrow,
            "frames_kline": self._rpc_frames_kline,
            "to_frame_dicts": self._rpc_to_frame_dicts,
            # 1.0 raw 41 命令直通
            "raw_commands": self._rpc_raw_commands,
            "raw_call": self._rpc_raw_call,
        }

    async def start(self) -> None:
        await self._td.start()
        self._started_at = time.time()
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port, limit=_MAX_FRAME_BYTES
        )
        addrs = ", ".join(str(sock.getsockname()) for sock in (self._server.sockets or []))
        log.info("pytdxdata RPC server listening on %s (version=%s, native=%s)", addrs, __version__, HAS_NATIVE)

    @property
    def bound_port(self) -> int:
        if self._server and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self.port

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        await self._td.close()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        log.debug("client connected: %s", peer)
        try:
            while True:
                try:
                    header = await reader.readexactly(_HEADER_STRUCT.size)
                except asyncio.IncompleteReadError:
                    break
                (size,) = _HEADER_STRUCT.unpack(header)
                if size == 0 or size > _MAX_FRAME_BYTES:
                    await self._send_response(
                        writer,
                        {
                            "id": None,
                            "ok": False,
                            "error": {"type": "ValueError", "message": f"invalid frame size: {size}"},
                        },
                    )
                    break
                raw_body = await reader.readexactly(size)
                req_id: Any = None
                try:
                    req = json.loads(raw_body.decode("utf-8"))
                    req_id = req.get("id")
                    method = req.get("method")
                    args = _decode_value(req.get("args") or [])
                    kwargs = _decode_value(req.get("kwargs") or {})
                    if not isinstance(method, str) or method not in self._handlers:
                        raise ValueError(f"未知 RPC 方法: {method!r}")
                    handler = self._handlers[method]
                    result = await handler(*args, **kwargs)
                    resp = {"id": req_id, "ok": True, "result": result}
                except Exception as exc:  # noqa: BLE001
                    resp = {
                        "id": req_id,
                        "ok": False,
                        "error": {"type": type(exc).__name__, "message": str(exc)},
                    }
                await self._send_response(writer, resp)
        except (ConnectionError, OSError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            log.debug("client disconnected: %s", peer)

    @staticmethod
    async def _send_response(writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
        data = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        writer.write(_HEADER_STRUCT.pack(len(data)) + data)
        await writer.drain()

    # ------------------------------------------------------------------ #
    # RPC 方法实现
    # ------------------------------------------------------------------ #

    async def _rpc_health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "version": __version__,
            "uptime_seconds": round(time.time() - self._started_at, 1),
            "has_native": HAS_NATIVE,
            "build_info": build_info(),
            "parquet_schema_version": parquet_schema_version(),
        }

    async def _rpc_methods(self) -> list[str]:
        return sorted(self._handlers)

    async def _rpc_native_info(self) -> dict[str, Any]:
        return {
            "version": __version__,
            "has_native": HAS_NATIVE,
            "build_info": build_info(),
            "parquet_schema_version": parquet_schema_version(),
        }

    async def _rpc_field_dictionary(
        self, name: str | None = None, section: str = "all"
    ) -> dict[str, Any]:
        dictionary = field_dictionary()
        if name is not None:
            info = dictionary.get("fields", {}).get(name)
            if info is None:
                raise ValueError(f"字段字典中不存在 {name!r}")
            return {"name": name, "definition": info}
        if section == "all":
            return dictionary
        if section not in {"fields", "conventions", "reconciliation"}:
            raise ValueError(
                f"未知 section={section!r}，可选：all/fields/conventions/reconciliation"
            )
        return {section: dictionary.get(section)}

    async def _rpc_get_universe(
        self, market: str | None = None, *, full_names: bool = True
    ) -> list[dict[str, Any]]:
        rows = await self._td.get_universe(
            None if market in (None, "all") else market, full_names=full_names
        )
        return _encode_value(rows)

    async def _rpc_ddb_get_universe(
        self,
        market: str | list[str] | None = None,
        *,
        data_types: str | list[str] | None = None,
        symbols: str | list[str] | None = None,
    ) -> list[dict[str, Any]]:
        cfg = DdbConfig.from_env()
        df = await asyncio.to_thread(
            ddb_get_universe,
            market,
            data_types=data_types,
            symbols=symbols,
            config=cfg,
        )
        return _serialize_ddb_frame(df)

    async def _rpc_sync_decimal_points(
        self, markets: list[str] | tuple[str, ...] = ("sh", "sz")
    ) -> dict[str, int]:
        return await self._td.sync_decimal_points(tuple(markets))

    async def _rpc_decimal_point_status(self) -> dict[str, Any]:
        return _encode_value(await self._td.decimal_point_status())

    async def _rpc_get_quotes(
        self,
        symbols: str | list[str],
        *,
        fields: list[int] | None = None,
        concurrency: int | None = None,
        pipeline: bool = True,
    ) -> list[dict[str, Any]]:
        rows = await self._td.get_quotes(
            symbols, fields=fields, concurrency=concurrency, pipeline=pipeline
        )
        return _encode_value(rows)

    async def _rpc_get_snapshot(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_snapshot(symbols))

    async def _rpc_get_auction(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_auction(symbols))

    async def _rpc_get_capital_flow(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_capital_flow(symbols))

    async def _rpc_get_bars(
        self,
        symbols: str | list[str],
        period: int | str = KlinePeriod.DAY,
        *,
        start: int = 0,
        count: int = 800,
        adjust: int | str | None = None,
        start_date: Any = None,
        end_date: Any = None,
        concurrency: int = 6,
        pipeline: int | None = None,
    ) -> list[dict[str, Any]]:
        bars = await self._td.get_bars(
            symbols,
            _parse_period(period),
            start=start,
            count=count,
            adjust=_parse_adjust(adjust),
            start_date=_parse_dt(start_date),
            end_date=_parse_dt(end_date),
            concurrency=concurrency,
            pipeline=pipeline,
        )
        return _encode_value(bars)

    async def _rpc_ddb_get_bars(
        self,
        symbols: str | list[str],
        period: int | str = KlinePeriod.DAY,
        *,
        start: int = 0,
        count: int | None = None,
        adjust: int | str | None = Adjust.NONE,
        start_date: Any = None,
        end_date: Any = None,
        fq_mode: str = "tdx",
        round_digits: int | None = None,
        normalize_vol: bool = False,
    ) -> list[dict[str, Any]]:
        adj = Adjust.NONE if adjust is None else _parse_adjust(adjust)
        assert adj is not None
        kp = _parse_ddb_period(period)
        s_dt = _parse_dt(start_date)
        e_dt = _parse_dt(end_date)
        cfg = DdbConfig.from_env()
        df = await asyncio.to_thread(
            ddb_get_bars,
            symbols,
            kp,
            start=start,
            count=count,
            adjust=adj,
            start_date=s_dt,
            end_date=e_dt,
            fq_mode=fq_mode,  # type: ignore[arg-type]
            round_digits=round_digits,
            normalize_vol=normalize_vol,
            config=cfg,
        )
        return _serialize_ddb_frame(df)

    async def _ddb_read(self, fn: Any, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        cfg = DdbConfig.from_env()
        df = await asyncio.to_thread(fn, *args, config=cfg, **kwargs)
        return _serialize_ddb_frame(df)

    async def _rpc_ddb_get_ticks(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
        normalize_vol: bool = False,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_ticks, symbols, start_date=start_date, end_date=end_date,
            limit=limit, normalize_vol=normalize_vol,
        )

    async def _rpc_ddb_get_auction(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_auction, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_minutes(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 2000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_minutes, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_capital_flow(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_capital_flow, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_daily_snapshot(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_daily_snapshot, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_finance_snapshot(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_finance_snapshot, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_financial_reports(
        self,
        symbols: str | list[str] | None = None,
        *,
        report_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        parse_fields: bool = True,
        limit: int | None = 500,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_financial_reports, symbols, report_date=report_date,
            start_date=start_date, end_date=end_date, parse_fields=parse_fields, limit=limit,
        )

    async def _rpc_ddb_get_industry_history(
        self,
        symbols: str | list[str] | None = None,
        *,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_industry_history, symbols, trading_date=trading_date,
            start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_block_members(
        self,
        board: str | None = None,
        *,
        category: int | None = None,
        symbols: str | list[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_block_members, board=board, category=category, symbols=symbols,
            trading_date=trading_date, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_boards(
        self,
        kind: str | None = None,
        *,
        symbols: str | list[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_boards, kind=kind, symbols=symbols, trading_date=trading_date,
            start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_index_members(
        self,
        index: str | None = None,
        *,
        symbols: str | list[str] | None = None,
        trading_date: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_index_members, index=index, symbols=symbols, trading_date=trading_date,
            start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_unusual(
        self,
        symbols: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 1000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_unusual, symbols, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_get_index_trade_stats(
        self,
        indexes: str | list[str] | None = None,
        *,
        start_date: Any = None,
        end_date: Any = None,
        limit: int | None = 2000,
    ) -> list[dict[str, Any]]:
        return await self._ddb_read(
            ddb_get_index_trade_stats, indexes, start_date=start_date, end_date=end_date, limit=limit,
        )

    async def _rpc_ddb_sync(
        self,
        dataset: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        key = str(dataset).strip().lower().replace("-", "_")
        runners: dict[str, Any] = {
            "universe": async_save_universe,
            "bars": async_save_history_bar,
            "xdxr": async_save_xdxr,
            "ticks": async_save_ticks,
            "auction": async_save_auction,
            "minutes": async_save_minutes,
            "capital_flow": async_save_capital_flow,
            "daily_snapshot": async_save_daily_snapshot,
            "snapshot": async_save_daily_snapshot,
            "finance_snapshot": async_save_finance_snapshot,
            "finance": async_save_finance_snapshot,
            "financial_reports": async_save_financial_reports,
            "industry_history": async_save_industry_history,
            "industry": async_save_industry_history,
            "block_members": async_save_block_members,
            "blocks": async_save_block_members,
            "boards": async_save_boards,
            "index_members": async_save_index_members,
            "unusual_events": async_save_unusual,
            "unusual": async_save_unusual,
            "index_trade_stats": async_save_index_trade_stats,
        }
        fn = runners.get(key)
        if fn is None:
            raise ValueError(f"未知同步数据集 {dataset!r}，可选：{sorted(runners)}")
        kwargs = dict(params or {})
        kwargs.setdefault("config", DdbConfig.from_env())
        kwargs.setdefault("td", self._td)
        if "show_progress" in inspect.signature(fn).parameters:
            kwargs.setdefault("show_progress", False)
        res = await fn(**kwargs)
        return _encode_value({"dataset": key, "result": res})

    async def _rpc_get_indicators(
        self,
        symbols: str | list[str],
        indicators: str | list[str],
        *,
        period: int | str = KlinePeriod.DAY,
        count: int = 30,
        adjust: int | str | None = None,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        ind_list = [indicators] if isinstance(indicators, str) else list(indicators)
        sets = await self._td.get_indicators(
            symbols,
            ind_list,
            period=_parse_period(period),
            count=count,
            adjust=_parse_adjust(adjust),
            params=params,
        )
        return _encode_value(sets)

    async def _rpc_get_ticks(
        self,
        symbols: str | list[str],
        *,
        date: int | None = None,
        start: int = 0,
        count: int | None = None,
        concurrency: int = 6,
    ) -> list[dict[str, Any]]:
        rows = await self._td.get_ticks(
            symbols, date=date, start=start, count=count, concurrency=concurrency
        )
        return _encode_value(rows)

    async def _rpc_get_minutes(
        self,
        symbols: str | list[str],
        *,
        date: int | None = None,
        sampling: bool = False,
        concurrency: int = 6,
    ) -> list[dict[str, Any]]:
        rows = await self._td.get_minutes(
            symbols, date=date, sampling=sampling, concurrency=concurrency
        )
        return _encode_value(rows)

    async def _rpc_get_xdxr(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_xdxr(symbols))

    async def _rpc_get_finance(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_finance(symbols))

    async def _rpc_get_price_limits(
        self,
        symbol: str,
        name: str | None = None,
        pre_close: float | None = None,
        listed_days: int = 9999,
    ) -> list[float | None]:
        used_pre = pre_close
        if used_pre is None:
            # validate symbol first before fetching quote
            await self._td.get_price_limits(symbol, name=name, pre_close=1.0, listed_days=listed_days)
            qs = await self._td.get_quotes(symbol)
            if qs:
                used_pre = qs[0].pre_close
        up, down = await self._td.get_price_limits(
            symbol, name=name, pre_close=used_pre, listed_days=listed_days
        )
        return [up, down]

    async def _rpc_get_f10(
        self,
        symbol: str,
        section: str | None = None,
        *,
        offset: int = 0,
        length: int = 65535,
    ) -> Any:
        res = await self._td.get_f10(symbol, section, offset=offset, length=length)
        return _encode_value(res)

    async def _rpc_get_market_stat(self) -> dict[str, Any]:
        return _encode_value(await self._td.get_market_stat())

    async def _rpc_get_unusual(
        self, market: str = "all", *, start: int = 0, count: int = 600
    ) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_unusual(market, start=start, count=count))

    async def _rpc_get_server_info(self) -> dict[str, Any]:
        return _encode_value(await self._td.get_server_info())

    async def _rpc_get_kline_offset(
        self, offset: int = 0, count: int = 1
    ) -> list[int]:
        total, returned = await self._td.get_kline_offset(offset=offset, count=count)
        return [total, returned]

    async def _rpc_get_boards(
        self, kind: str = "all", *, count: int = 10000
    ) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_boards(kind, count=count))

    async def _rpc_get_board_members(
        self,
        board: str,
        count: int = 100000,
        sort_type: int = 0,
        *,
        fields: list[int] | None = None,
    ) -> list[dict[str, Any]]:
        return _encode_value(
            await self._td.get_board_members(
                board, count=count, sort_type=sort_type, fields=fields
            )
        )

    async def _rpc_get_board_of(self, symbols: str | list[str]) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_board_of(symbols))

    async def _rpc_get_board_summary(self, board: str) -> dict[str, Any]:
        return _encode_value(await self._td.get_board_summary(board))

    async def _rpc_get_board_ranking(
        self, kind: str = "industry", *, top_n: int = 20
    ) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_board_ranking(kind, top_n=top_n))

    async def _rpc_get_board_change_ranking(
        self, kind: str = "industry", *, days: int = 20, top_n: int = 20
    ) -> list[dict[str, Any]]:
        return _encode_value(
            await self._td.get_board_change_ranking(kind, days=days, top_n=top_n)
        )

    async def _rpc_get_index_members(
        self,
        index: str,
        *,
        count: int = 100000,
        fields: list[int] | None = None,
    ) -> list[dict[str, Any]]:
        return _encode_value(
            await self._td.get_index_members(index, count=count, fields=fields)
        )

    async def _rpc_get_index_trade_stats(
        self,
        index: str,
        date: int | None = None,
        *,
        concurrency: int = 24,
        batch_size: int = 50,
        members: list[str] | None = None,
        skip_errors: bool = True,
        cumulative: bool = False,
    ) -> dict[str, Any]:
        st = await self._td.get_index_trade_stats(
            index,
            date=date,
            concurrency=concurrency,
            batch_size=batch_size,
            members=members,
            skip_errors=skip_errors,
        )
        return _encode_value(st, _seen_stats_cum=cumulative)

    async def _rpc_get_index_trade_stats_multi(
        self,
        index: str,
        dates: list[int | None],
        *,
        concurrency: int = 24,
        batch_size: int = 50,
        skip_errors: bool = True,
        cumulative: bool = False,
    ) -> list[dict[str, Any]]:
        stats = await self._td.get_index_trade_stats_multi(
            index,
            dates,
            concurrency=concurrency,
            batch_size=batch_size,
            skip_errors=skip_errors,
        )
        return _encode_value(stats, _seen_stats_cum=cumulative)

    async def _rpc_get_file(self, name: str) -> dict[str, Any]:
        return _encode_value(await self._td.get_file(name))

    async def _rpc_get_block_parsed(self, filename: str) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_block_parsed(filename))

    async def _rpc_get_industry_map(self) -> dict[str, dict[str, Any]]:
        return _encode_value(await self._td.get_industry_map())

    async def _rpc_get_financial_file_infos(self) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_financial_file_infos())

    async def _rpc_get_financial_records_parsed(
        self, filename: str
    ) -> list[dict[str, Any]]:
        return _encode_value(await self._td.get_financial_records_parsed(filename))

    # ---- 导出：Parquet / Arrow / DataFrame ----

    @staticmethod
    def _looks_like_quotes(rows: list[Any], model: str | None) -> bool:
        if model == "SecurityQuote":
            return True
        if rows and isinstance(rows[0], dict):
            return {"price", "pre_close", "bid", "ask"} <= set(rows[0])
        return rows and isinstance(rows[0], SecurityQuote)

    async def _rpc_to_parquet_bytes(
        self, data: Any, *, model: str | None = None
    ) -> dict[str, Any]:
        rows = data if isinstance(data, list) else [data]
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "out.parquet"
            if HAS_NATIVE and rows and self._looks_like_quotes(rows, model):
                native_to_parquet(rows, dest, cmd="GetSecurityQuotesCmd")
            else:
                await self._td.to_parquet(data, dest, model=model)
            return _encode_value(dest.read_bytes())

    async def _rpc_to_arrow_bytes(
        self, data: Any, *, model: str | None = None
    ) -> dict[str, Any]:
        table = await self._td.to_arrow(data, model=model)
        import pyarrow as pa  # type: ignore[import-not-found]

        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return _encode_value(sink.getvalue().to_pybytes())

    async def _rpc_export_quotes_parquet(
        self, symbols: str | list[str], *, fields: list[int] | None = None
    ) -> dict[str, Any]:
        rows = await self._td.get_quotes(symbols, fields=fields)
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "quotes.parquet"
            await self._td.to_parquet(rows, dest)
            return _encode_value(dest.read_bytes())

    async def _rpc_export_kline_parquet(
        self,
        symbols: str | list[str],
        period: int | str = KlinePeriod.DAY,
        *,
        count: int = 30,
        adjust: int | str | None = None,
    ) -> dict[str, Any]:
        bars = await self._td.get_bars(
            symbols,
            _parse_period(period),
            count=count,
            adjust=_parse_adjust(adjust),
        )
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "kline.parquet"
            await self._td.to_parquet(bars, dest)
            return _encode_value(dest.read_bytes())

    async def _rpc_export_quotes_arrow(
        self, symbols: str | list[str]
    ) -> dict[str, Any]:
        rows = await self._td.get_quotes(symbols)
        return await self._rpc_to_arrow_bytes(rows, model="SecurityQuote")

    async def _rpc_export_kline_arrow(
        self,
        symbols: str | list[str],
        period: int | str = KlinePeriod.DAY,
        *,
        count: int = 30,
        adjust: int | str | None = None,
    ) -> dict[str, Any]:
        bars = await self._td.get_bars(
            symbols,
            _parse_period(period),
            count=count,
            adjust=_parse_adjust(adjust),
        )
        return await self._rpc_to_arrow_bytes(bars, model="SecurityBar")

    async def _rpc_frames_kline(
        self,
        symbols: str | list[str],
        period: int | str = KlinePeriod.DAY,
        *,
        count: int = 30,
        adjust: int | str | None = None,
        backend: str = "polars",
    ) -> dict[str, Any]:
        if backend not in BACKENDS:
            raise ValueError(f"未知 backend={backend!r}，可选：{BACKENDS}")
        bars = await self._td.get_bars(
            symbols,
            _parse_period(period),
            count=count,
            adjust=_parse_adjust(adjust),
        )
        return await self._rpc_to_frame_dicts(bars, backend=backend, model="SecurityBar")

    async def _rpc_to_frame_dicts(
        self,
        data: Any,
        *,
        backend: str = "polars",
        model: str | None = None,
    ) -> dict[str, Any]:
        if backend not in BACKENDS:
            raise ValueError(f"未知 backend={backend!r}，可选：{BACKENDS}")
        frame = to_frame(data, backend=backend, model=model)
        columns = list(frame.columns)
        if backend == "polars":
            rows = frame.to_dicts()
        else:
            rows = frame.to_dict(orient="records")
        return {
            "backend": backend,
            "columns": columns,
            "row_count": len(rows),
            "rows": _encode_value(rows),
        }

    # ---- raw 41 命令直通 ----

    async def _rpc_raw_commands(self) -> dict[str, dict[str, Any]]:
        return {name: asdict(spec) for name, spec in raw.COMMANDS.items()}

    async def _rpc_raw_call(
        self,
        method: str,
        *,
        kwargs: dict[str, Any] | None = None,
        host: str | None = None,
        port: int | None = None,
        ex_handshake: str | None = None,
        timeout: float = 5.0,
    ) -> Any:
        spec = raw.COMMANDS.get(method)
        if spec is None:
            raise ValueError(f"未知 raw 命令: {method!r}")
        coerced = _coerce_raw_kwargs(method, kwargs or {})
        fn = getattr(raw.TdxSession, method)
        inspect.signature(fn).bind(None, **coerced)
        async with await _open_raw_session(
            spec.channel,
            host=host,
            port=port,
            ex_handshake=ex_handshake,
            timeout=timeout,
        ) as session:
            result = await getattr(session, method)(**coerced)
        return _encode_value(result)


async def _run_cli(args: argparse.Namespace) -> None:
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    server = TdxRpcServer(
        host=args.host,
        port=args.port,
        cache_dir=None if args.no_cache else args.cache_dir,
        pool_min=args.pool_min,
        pool_max=args.pool_max,
        timeout=args.timeout,
    )
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    async with server:
        log.info("RPC 服务已就绪: %s:%s", server.host, server.bound_port)
        serve_task = asyncio.create_task(server.serve_forever())
        stop_task = asyncio.create_task(stop_event.wait())
        done, pending = await asyncio.wait(
            {serve_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
        for task in done:
            if not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    raise exc


def main() -> None:
    parser = argparse.ArgumentParser(description="pytdxdata 1.0.0 RPC 服务端")
    parser.add_argument("--host", default="0.0.0.0", help="监听地址（默认 0.0.0.0）")
    parser.add_argument("--port", type=int, default=10088, help="监听端口（默认 10088）")
    parser.add_argument("--cache-dir", default="./tdx_cache", help="磁盘缓存目录")
    parser.add_argument("--no-cache", action="store_true", help="禁用磁盘缓存")
    parser.add_argument("--pool-min", type=int, default=4, help="连接池最小连接数")
    parser.add_argument("--pool-max", type=int, default=16, help="连接池最大连接数")
    parser.add_argument("--timeout", type=float, default=5.0, help="上游超时时间（秒）")
    parser.add_argument("--log-level", default="INFO", help="日志级别")
    args = parser.parse_args()
    asyncio.run(_run_cli(args))


if __name__ == "__main__":
    main()
