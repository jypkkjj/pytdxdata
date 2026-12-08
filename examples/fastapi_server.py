"""pytdxdata 1.0.0 长驻服务完整示例（FastAPI）。

覆盖 pytdxdata 1.0.0 全部对外接口：
- `TdxData` 全部 35 个统一聚合方法（标的清单 / 报价 / K线 / 指标 / 逐笔 / 分时 /
  基本面 / 市场统计 / 板块 / 指数成分成交汇总 / 服务器文件 / 小数位同步 / Arrow & Parquet 导出）
- `tdx_ddb.get_bars` / `tdx_ddb.get_universe`（DolphinDB 本地标的清单、K线与前/后复权读取：`/ddb/universe`、`/ddb/bars`、`/ddb/bars/{symbol}`）
- `pytdxdata.frames`（Polars / Pandas DataFrame 输出）
- `pytdxdata._native` & `pytdxdata.fields`（Rust 扩展信息与 142 字段字典）
- `pytdxdata.raw.TdxSession`（41 个底层协议 Cmd 1:1 直通）

运行：
    uv sync --group demo                # 安装 fastapi + uvicorn（demo 依赖组）
    uv run uvicorn examples.fastapi_server:app --port 16667

然后在浏览器打开交互式文档： http://192.168.50.184:16667/docs

要点：
- TdxData 在 lifespan 里**只创建一次**并挂到 app.state，全局复用连接池 + Rust/SQLite 缓存；
  ⛔ 千万不要在每个请求里新建 TdxData（等于每请求重建连接池）。
- 数据来自通达信公开服务器，有 15 分钟延时，仅供研究学习。
"""
from __future__ import annotations

import asyncio
import base64
import inspect
import json
import math
import os
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from dataclasses import asdict, is_dataclass
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import Body, FastAPI, HTTPException, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from pytdxdata import TdxData, __version__, raw
from pytdxdata._native import (
    HAS_NATIVE,
    NativeUnavailable,
    build_info,
    field_dictionary,
    parquet_schema_version,
)
from pytdxdata.config import get_ex_handshakes, get_ex_hosts, get_mac_hosts, get_standard_hosts
from pytdxdata.frames import BACKENDS, FrameBackendError, to_frame
from pytdxdata.models import Adjust, ExMarket, KlinePeriod, Market
from pytdxdata.pool.connection import TdxConnection
from pytdxdata.pool.ex_connection import ExTdxConnection
from pytdxdata.symbols import parse_symbol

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

# CLI 同款周期别名 -> KlinePeriod（含 YEAR_ALT）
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
_ADJUSTS: dict[str, Adjust] = {"none": Adjust.NONE, "qfq": Adjust.QFQ, "hfq": Adjust.HFQ}
_MARKETS = {"all", "sz", "sh", "bj", "hk", "us", "cffex", "zz", "dl", "shf", "gz"}
_BOARD_KINDS = {"all", "industry", "concept", "style"}
_INDICATORS = {"MACD", "KDJ", "RSI", "BOLL", "MA", "EMA"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    raw_cache = os.getenv("TDX_CACHE_DIR", "./tdx_cache").strip()
    cache_path = None if raw_cache.lower() in ("", "none") else Path(raw_cache)
    # 整个进程只建这一个实例：三连接池 + Rust/SQLite 双层缓存都挂在它上面
    async with TdxData(
        cache_dir=cache_path,   # 磁盘缓存（SQLite WAL），重启后仍有效
        pool_min=4,
        pool_max=16,
        timeout=5.0,
    ) as td:
        app.state.td = td
        app.state.started_at = time.time()
        yield
    # 退出 lifespan 时 TdxData.__aexit__ 自动关闭全部连接池并 flush 缓存


app = FastAPI(
    title="pytdxdata API",
    description=(
        f"通达信行情数据 HTTP 接口（pytdxdata {__version__}，数据 15 分钟延时，仅供研究学习）"
    ),
    version=__version__,
    lifespan=lifespan,
)


def _td(request: Request) -> TdxData:
    return request.app.state.td


def _dump(obj: Any) -> Any:
    """统一递归序列化：dataclass / __slots__ / bytes / 容器。"""
    if is_dataclass(obj) and not isinstance(obj, type):
        return asdict(obj)
    if isinstance(obj, bytes):
        return {
            "encoding": "base64",
            "size": len(obj),
            "data": base64.b64encode(obj).decode("ascii"),
        }
    if isinstance(obj, (list, tuple)):
        return [_dump(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _dump(v) for k, v in obj.items()}
    if hasattr(type(obj), "__slots__"):
        return {
            name: _dump(getattr(obj, name))
            for name in type(obj).__slots__
            if hasattr(obj, name)
        }
    return obj


def _check_symbol(symbol: str) -> None:
    """标的写法不合法 -> 400（如股票忘带市场前缀、拼错前缀等）。"""
    try:
        parse_symbol(symbol)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _split_symbols(symbols: str) -> list[str]:
    """逗号分隔的多标的参数：拆分、去空格、逐个校验。"""
    symbol_list = [s.strip() for s in symbols.split(",") if s.strip()]
    if not symbol_list:
        raise HTTPException(400, "symbols 不能为空")
    for s in symbol_list:
        _check_symbol(s)
    return symbol_list


def _period(value: str) -> KlinePeriod:
    if value not in _PERIODS:
        raise HTTPException(400, f"未知 period={value!r}，可选：{sorted(_PERIODS)}")
    return _PERIODS[value]


def _adjust(value: str) -> Adjust:
    if value not in _ADJUSTS:
        raise HTTPException(400, f"未知 adjust={value!r}，可选：{sorted(_ADJUSTS)}")
    return _ADJUSTS[value]


def _ddb_period(value: str) -> KlinePeriod:
    key = value.strip().lower()
    if key in _PERIODS:
        return _PERIODS[key]
    _, kp = parse_ddb_period(value)
    return kp


def _ddb_fq_mode(value: str) -> str:
    key = value.strip().lower()
    if key not in ("tdx", "ratio"):
        raise HTTPException(400, f"未知 fq_mode={value!r}，可选：['ratio', 'tdx']")
    return key


def _parse_ddb_markets(value: str) -> str | list[str]:
    parts = [p.strip().lower() for p in value.split(",") if p.strip()]
    if not parts:
        raise HTTPException(400, "market 不能为空")
    if len(parts) == 1:
        return parts[0]
    return parts


def _parse_ddb_data_types(value: str) -> list[str]:
    parts = [p.strip().lower() for p in value.split(",") if p.strip()]
    if not parts:
        raise HTTPException(400, "data_types 不能为空")
    return parts


def _parse_fields(fields: str | None) -> list[int] | None:
    if not fields:
        return None
    out: list[int] = []
    for part in fields.split(","):
        token = part.strip()
        if not token:
            continue
        try:
            val = int(token, 0)
        except ValueError as exc:
            raise HTTPException(
                400, f"fields 包含非法字段位 {token!r}，请传十进制或 0x 十六进制（如 0x00,0x04,0x38）"
            ) from exc
        if not 0 <= val <= 0xFFFF:
            raise HTTPException(400, f"fields 字段位越界: {val}")
        out.append(val)
    return out or None


def _parse_dt(value: str | None, param_name: str) -> datetime | None:
    if not value:
        return None
    s = value.strip()
    if s.isdigit() and len(s) == 8:
        s = f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    try:
        return datetime.fromisoformat(s)
    except ValueError as exc:
        raise HTTPException(
            400, f"{param_name} 日期时间格式无效: {value!r}（支持 YYYYMMDD / YYYY-MM-DD / ISO8601）"
        ) from exc


def _parse_indicator_names(indicators: str) -> list[str]:
    names = [s.strip().upper() for s in indicators.split(",") if s.strip()]
    if not names:
        raise HTTPException(400, "indicators 不能为空")
    bad = [n for n in names if n not in _INDICATORS]
    if bad:
        raise HTTPException(400, f"未知指标 {bad}，可选：{sorted(_INDICATORS)}")
    return names


def _parse_indicator_params(params: str | None) -> dict | None:
    if not params:
        return None
    try:
        obj = json.loads(params)
    except json.JSONDecodeError as exc:
        raise HTTPException(400, f"params 不是合法 JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise HTTPException(400, 'params 必须是 JSON 对象，如 {"MA": {"period": 10}}')
    return obj


def _serialize_bar(b) -> dict[str, Any]:
    return {
        "symbol": b.symbol,
        "datetime": str(b.datetime),
        "trading_date": b.trading_date,
        "open": b.open,
        "high": b.high,
        "low": b.low,
        "close": b.close,
        "vol": b.vol,
        "amount": b.amount,
        "settle": b.settle,
        "position": b.position,
    }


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


def _serialize_minute(m) -> dict[str, Any]:
    d = asdict(m)
    if m.date:
        d["datetime"] = str(m.datetime)
        d["trading_date"] = m.trading_date
    return d


def _serialize_xdxr(r) -> dict[str, Any]:
    d = asdict(r)
    d["date"] = r.date
    return d


def _serialize_index_stats(st, *, cumulative: bool = False) -> dict[str, Any]:
    d = asdict(st)
    d["trade_count_available"] = st.trade_count_available
    if cumulative:
        d["cumulative"] = [asdict(m) for m in st.cumulative()]
    return d


# ---------- 全局异常映射 ----------

@app.exception_handler(ValueError)
async def value_error_handler(request: Request, exc: ValueError):
    """参数/标的/市场校验失败统一成 400。"""
    return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.exception_handler(FrameBackendError)
async def missing_backend_handler(request: Request, exc: FrameBackendError):
    """可选依赖（pyarrow / polars / pandas）未安装 -> 501。"""
    return JSONResponse(status_code=501, content={"detail": str(exc)})


@app.exception_handler(NativeUnavailable)
async def native_unavailable_handler(request: Request, exc: NativeUnavailable):
    """Rust _core 扩展不可用 -> 501。"""
    return JSONResponse(status_code=501, content={"detail": str(exc)})


@app.exception_handler(Exception)
async def upstream_error_handler(request: Request, exc: Exception):
    """把上游网络/解析异常统一成 502，避免泄漏内部堆栈。"""
    return JSONResponse(
        status_code=502,
        content={"detail": f"upstream error: {type(exc).__name__}: {exc}"},
    )


# ---------- 健康检查 / 元信息 / 权威小数位 ----------

@app.get("/health", summary="健康检查（含版本与 Rust 核心状态）")
async def health(request: Request):
    return {
        "status": "ok",
        "version": __version__,
        "uptime_seconds": round(time.time() - request.app.state.started_at, 1),
        "has_native": HAS_NATIVE,
        "build_info": build_info(),
    }


@app.get("/meta/native", summary="Rust _core 扩展与 Parquet schema 版本")
async def meta_native():
    return {
        "version": __version__,
        "has_native": HAS_NATIVE,
        "build_info": build_info(),
        "parquet_schema_version": parquet_schema_version(),
    }


@app.get("/meta/fields", summary="1.0 字段字典（142 字段 + 11 约定 + 对账矩阵）")
async def meta_fields(
    name: str | None = Query(None, description="只查单个字段名（如 close / vol / settle）"),
    section: str = Query("all", description="all / fields / conventions / reconciliation"),
):
    dictionary = field_dictionary()
    if name is not None:
        info = dictionary.get("fields", {}).get(name)
        if info is None:
            raise HTTPException(404, f"字段字典中不存在 {name!r}")
        return {"name": name, "definition": info}
    if section == "all":
        return dictionary
    if section not in {"fields", "conventions", "reconciliation"}:
        raise HTTPException(400, f"未知 section={section!r}，可选：all/fields/conventions/reconciliation")
    return {section: dictionary.get(section)}


@app.get("/decimal-points/status", summary="权威价格小数位表当前状态")
async def decimal_point_status(request: Request):
    return await _td(request).decimal_point_status()


@app.post("/decimal-points/sync", summary="手动同步权威价格小数位表（sh/sz/bj）")
async def sync_decimal_points(
    request: Request,
    markets: str = Query("sh,sz", description="逗号分隔的 A股市场，如 sh,sz"),
):
    items = [m.strip().lower() for m in markets.split(",") if m.strip()]
    if not items:
        raise HTTPException(400, "markets 不能为空")
    bad = [m for m in items if m not in {"sh", "sz", "bj"}]
    if bad:
        raise HTTPException(400, f"权威小数位表仅支持 A股市场 sh/sz/bj，收到: {bad}")
    return await _td(request).sync_decimal_points(items)


# ---------- 标的清单 / 报价 / 快照 / 竞价 / 资金流 ----------

@app.get("/universe", summary="标的代码列表（A股+港股+美股+期货…，缓存 1 天）")
async def universe(
    request: Request,
    market: str = Query("all", description="all/sz/sh/bj/hk/us/cffex/zz/dl/shf/gz（或扩展市场枚举名如 hk_gem）"),
    limit: int = Query(1000, ge=0, description="返回条数上限，0 = 全部（全市场有数万条，慎用）"),
    full_names: bool = Query(True, description="是否补全被 8 字节截断的 A股完整中文名称（如 软件ETF富国）"),
):
    if market != "all" and market not in _MARKETS and market.upper() not in ExMarket.__members__:
        raise HTTPException(400, f"未知 market={market!r}，可选：{sorted(_MARKETS)} 或 ExMarket 枚举名")
    rows = await _td(request).get_universe(
        None if market == "all" else market, full_names=full_names
    )
    total = len(rows)
    items = rows if limit == 0 else rows[:limit]
    return jsonable_encoder({
        "market": market,
        "total": total,
        "returned": len(items),
        "items": [asdict(r) for r in items],
    })


@app.get("/quotes", summary="批量报价（支持跨市场、>80 自动切批、单连接流水线、自定义字段位）")
async def quotes(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001,hk00700,cffex:IFL0"),
    fields: str | None = Query(None, description="可选自定义字段位（走 MAC/EX 0x122B），如 0x00,0x04,0x38"),
    concurrency: int | None = Query(None, ge=1, le=64, description="连接并发数（缺省自适应）"),
    pipeline: bool = Query(True, description="是否启用单连接流水线（仅标准通道批量有效）"),
):
    symbol_list = _split_symbols(symbols)
    bits = _parse_fields(fields)
    result = await _td(request).get_quotes(
        symbol_list, fields=bits, concurrency=concurrency, pipeline=pipeline
    )
    return jsonable_encoder([asdict(q) for q in result])


@app.get("/snapshot", summary="标的状态快照（ST判断/上市天数/涨跌停推导）")
async def snapshot(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    rows = await _td(request).get_snapshot(_split_symbols(symbols))
    return jsonable_encoder([asdict(s) for s in rows])


@app.get("/auction", summary="集合竞价数据（A股 MAC 通道，缓存 60 秒）")
async def auction(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    rows = await _td(request).get_auction(_split_symbols(symbols))
    return jsonable_encoder([asdict(a) for a in rows])


@app.get("/capital-flow", summary="资金流向（超大型/大型/中型/小型净流入，缓存 60 秒）")
async def capital_flow(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    rows = await _td(request).get_capital_flow(_split_symbols(symbols))
    return jsonable_encoder([asdict(c) for c in rows])


# ---------- K线 / 技术指标 ----------

@app.get("/kline", summary="批量 K线（多标的并发流水线，支持日期区间倒推/二分）")
async def kline_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001,hk00700"),
    period: str = Query("day", description="min1/min3/min5/min15/min30/min60/day/week/month/season/year/year_alt"),
    start: int = Query(0, ge=0, description="起始偏移（与 start_date/end_date 互斥）"),
    count: int = Query(30, ge=1, le=20000),
    adjust: str = Query("none", description="none/qfq(前复权)/hfq(后复权)"),
    start_date: str | None = Query(None, description="开始日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    end_date: str | None = Query(None, description="结束日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    concurrency: int = Query(6, ge=1, le=32),
    pipeline: int | None = Query(None, ge=1, le=64, description="批量流水线深度（1=关闭流水线）"),
):
    symbol_list = _split_symbols(symbols)
    bars = await _td(request).get_bars(
        symbol_list,
        _period(period),
        start=start,
        count=count,
        adjust=_adjust(adjust),
        start_date=_parse_dt(start_date, "start_date"),
        end_date=_parse_dt(end_date, "end_date"),
        concurrency=concurrency,
        pipeline=pipeline,
    )
    return jsonable_encoder([_serialize_bar(b) for b in bars])


@app.get("/kline/{symbol}", summary="单标的 K线（任意市场：A股/港股/美股/期货/指数）")
async def kline(
    request: Request,
    symbol: str,
    period: str = Query("day", description="min1/min3/min5/min15/min30/min60/day/week/month/season/year/year_alt"),
    start: int = Query(0, ge=0),
    count: int = Query(30, ge=1, le=20000),
    adjust: str = Query("none", description="none/qfq(前复权)/hfq(后复权)"),
    start_date: str | None = Query(None, description="开始日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    end_date: str | None = Query(None, description="结束日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    concurrency: int = Query(6, ge=1, le=32),
    pipeline: int | None = Query(None, ge=1, le=64),
):
    _check_symbol(symbol)
    bars = await _td(request).get_bars(
        symbol,
        _period(period),
        start=start,
        count=count,
        adjust=_adjust(adjust),
        start_date=_parse_dt(start_date, "start_date"),
        end_date=_parse_dt(end_date, "end_date"),
        concurrency=concurrency,
        pipeline=pipeline,
    )
    return jsonable_encoder([_serialize_bar(b) for b in bars])


# ---------- DolphinDB 本地标的清单、行情与复权读取 (tdx_ddb) ----------

@app.get("/ddb/universe", summary="读取 DolphinDB 本地标的清单（支持按市场 / stock,index,etf / 标的过滤）")
async def ddb_universe(
    market: str = Query(
        "all",
        description="市场或资产类别过滤：all/sz/sh/bj/hk/us/stock/index/etf 或逗号分隔（如 sh,sz / stock,etf / sh,etf）",
    ),
    data_types: str | None = Query(None, description="可选资产类别（沪深）：stock/index/etf/all 或逗号分隔组合"),
    symbols: str | None = Query(None, description="可选标的代码过滤，逗号分隔，如 sz000001,sh600000"),
    offset: int = Query(0, ge=0, description="分页起始偏移"),
    limit: int = Query(1000, ge=0, description="返回条数上限，0 = 全部（全市场约 5 万条，慎用）"),
):
    market_arg = _parse_ddb_markets(market)
    types_arg = _parse_ddb_data_types(data_types) if data_types is not None else None
    sym_list = _split_symbols(symbols) if symbols is not None else None
    cfg = DdbConfig.from_env()
    df = await asyncio.to_thread(
        ddb_get_universe,
        market_arg,
        data_types=types_arg,
        symbols=sym_list,
        config=cfg,
    )
    all_rows = _serialize_ddb_frame(df)
    total = len(all_rows)
    items = all_rows[offset:] if limit == 0 else all_rows[offset : offset + limit]
    return jsonable_encoder({
        "market": market,
        "data_types": data_types,
        "total": total,
        "returned": len(items),
        "items": items,
    })


async def _query_ddb_bars(
    symbols: str | list[str],
    *,
    period: str,
    start: int,
    count: int | None,
    adjust: str,
    start_date: str | None,
    end_date: str | None,
    fq_mode: str,
    round_digits: int | None,
    normalize_vol: bool = False,
) -> list[dict[str, Any]]:
    kp = _ddb_period(period)
    adj = _adjust(adjust)
    mode = _ddb_fq_mode(fq_mode)
    s_dt = _parse_dt(start_date, "start_date")
    e_dt = _parse_dt(end_date, "end_date")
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
        fq_mode=mode,  # type: ignore[arg-type]
        round_digits=round_digits,
        normalize_vol=normalize_vol,
        config=cfg,
    )
    return _serialize_ddb_frame(df)


async def _run_ddb_read(fn: Any, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
    cfg = DdbConfig.from_env()
    df = await asyncio.to_thread(fn, *args, config=cfg, **kwargs)
    return _serialize_ddb_frame(df)


@app.get("/ddb/bars", summary="批量读取 DolphinDB 本地 K线（支持本地前/后复权、港美股及期货）")
async def ddb_bars_batch(
    symbols: str = Query(..., description="逗号分隔，如 sz000001,sh600000,hk00700,cffex:IFL0"),
    period: str = Query("day", description="day/min1/min5/min30 等（兼容 min_1/min_5 等写法）"),
    start: int = Query(0, ge=0, description="起始偏移（未传日期区间且 count 指定时从最新倒数）"),
    count: int | None = Query(None, ge=0, description="返回条数；不传且无日期区间时返回全部历史"),
    adjust: str = Query("none", description="none / qfq(前复权) / hfq(后复权)"),
    start_date: str | None = Query(None, description="开始日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    end_date: str | None = Query(None, description="结束日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    fq_mode: str = Query("tdx", description="复权算法：tdx(通达信精确递推) / ratio(等比复权因子)"),
    round_digits: int | None = Query(None, ge=0, le=8, description="价格小数位四舍五入位数"),
    normalize_vol: bool = Query(False, description="是否将港股主板(手)/转债(手) vol 统一折算为股/张"),
):
    symbol_list = _split_symbols(symbols)
    rows = await _query_ddb_bars(
        symbol_list,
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
    return jsonable_encoder(rows)


@app.get("/ddb/bars/{symbol}", summary="单标的读取 DolphinDB 本地 K线（支持本地前/后复权、港美股及期货）")
async def ddb_bars(
    symbol: str,
    period: str = Query("day", description="day/min1/min5/min30 等（兼容 min_1/min_5 等写法）"),
    start: int = Query(0, ge=0, description="起始偏移（未传日期区间且 count 指定时从最新倒数）"),
    count: int | None = Query(None, ge=0, description="返回条数；不传且无日期区间时返回全部历史"),
    adjust: str = Query("none", description="none / qfq(前复权) / hfq(后复权)"),
    start_date: str | None = Query(None, description="开始日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    end_date: str | None = Query(None, description="结束日期/时间（YYYYMMDD / YYYY-MM-DD / ISO8601）"),
    fq_mode: str = Query("tdx", description="复权算法：tdx(通达信精确递推) / ratio(等比复权因子)"),
    round_digits: int | None = Query(None, ge=0, le=8, description="价格小数位四舍五入位数"),
    normalize_vol: bool = Query(False, description="是否将港股主板(手)/转债(手) vol 统一折算为股/张"),
):
    _check_symbol(symbol)
    rows = await _query_ddb_bars(
        symbol,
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
    return jsonable_encoder(rows)


@app.get("/ddb/ticks", summary="读取 DolphinDB 逐笔成交")
async def ddb_ticks(
    symbols: str | None = Query(None, description="可选逗号分隔标的代码"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
    normalize_vol: bool = Query(False),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    rows = await _run_ddb_read(
        ddb_get_ticks, sym_list, start_date=start_date, end_date=end_date,
        limit=limit or None, normalize_vol=normalize_vol,
    )
    return jsonable_encoder(rows)


@app.get("/ddb/ticks/{symbol}", summary="单标的读取 DolphinDB 逐笔成交")
async def ddb_ticks_one(
    symbol: str,
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
    normalize_vol: bool = Query(False),
):
    _check_symbol(symbol)
    rows = await _run_ddb_read(
        ddb_get_ticks, symbol, start_date=start_date, end_date=end_date,
        limit=limit or None, normalize_vol=normalize_vol,
    )
    return jsonable_encoder(rows)


@app.get("/ddb/auction", summary="读取 DolphinDB 集合竞价明细")
async def ddb_auction(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(ddb_get_auction, sym_list, start_date=start_date, end_date=end_date, limit=limit or None)
    )


@app.get("/ddb/minutes", summary="读取 DolphinDB 分时走势")
async def ddb_minutes(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(2000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(ddb_get_minutes, sym_list, start_date=start_date, end_date=end_date, limit=limit or None)
    )


@app.get("/ddb/capital-flow", summary="读取 DolphinDB 资金流向历史")
async def ddb_capital_flow(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(ddb_get_capital_flow, sym_list, start_date=start_date, end_date=end_date, limit=limit or None)
    )


@app.get("/ddb/snapshot", summary="读取 DolphinDB 个股特征快照历史（含换手率）")
async def ddb_snapshot(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(ddb_get_daily_snapshot, sym_list, start_date=start_date, end_date=end_date, limit=limit or None)
    )


@app.get("/ddb/finance", summary="读取 DolphinDB 财务快照历史")
async def ddb_finance(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(ddb_get_finance_snapshot, sym_list, start_date=start_date, end_date=end_date, limit=limit or None)
    )


@app.get("/ddb/financial-reports", summary="读取 DolphinDB 专业历史财报 (gpcw)")
async def ddb_financial_reports(
    symbols: str | None = Query(None),
    report_date: str | None = Query(None, description="报告期 YYYY-MM-DD / YYYYMMDD"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    parse_fields: bool = Query(True),
    limit: int = Query(500, ge=0, le=10000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_financial_reports,
            sym_list,
            report_date=report_date,
            start_date=start_date,
            end_date=end_date,
            parse_fields=parse_fields,
            limit=limit or None,
        )
    )


@app.get("/ddb/industry", summary="读取 DolphinDB 行业分类历史映射")
async def ddb_industry(
    symbols: str | None = Query(None),
    trading_date: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_industry_history, sym_list, trading_date=trading_date,
            start_date=start_date, end_date=end_date, limit=limit or None,
        )
    )


@app.get("/ddb/blocks", summary="读取 DolphinDB 板块成分历史快照")
async def ddb_blocks(
    board: str | None = Query(None, description="板块名称，如 白酒"),
    category: int | None = Query(None, description="0=行业 1=地域 2=概念 3=风格"),
    symbols: str | None = Query(None),
    trading_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_block_members, board=board, category=category, symbols=sym_list,
            trading_date=trading_date, limit=limit or None,
        )
    )


@app.get("/ddb/boards", summary="读取 DolphinDB 板块行情历史快照")
async def ddb_boards(
    kind: str = Query("all", description="all/industry/concept/style"),
    symbols: str | None = Query(None),
    trading_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_boards, kind=kind, symbols=sym_list,
            trading_date=trading_date, limit=limit or None,
        )
    )


@app.get("/ddb/index-members", summary="读取 DolphinDB 指数成分历史清单")
async def ddb_index_members(
    index: str | None = Query(None, description="如 sh000300 / 000300"),
    symbols: str | None = Query(None),
    trading_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_index_members, index=index, symbols=sym_list,
            trading_date=trading_date, limit=limit or None,
        )
    )


@app.get("/ddb/unusual", summary="读取 DolphinDB 市场异动事件")
async def ddb_unusual(
    symbols: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(1000, ge=0, le=50000),
):
    sym_list = _split_symbols(symbols) if symbols is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_unusual, sym_list, start_date=start_date, end_date=end_date, limit=limit or None
        )
    )


@app.get("/ddb/index-trade-stats", summary="读取 DolphinDB 指数成分分钟笔数汇总")
async def ddb_index_trade_stats(
    index: str | None = Query(None, description="逗号分隔指数代码，如 sh000300,sh000016"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    limit: int = Query(2000, ge=0, le=50000),
):
    idx_list = _split_symbols(index) if index is not None else None
    return jsonable_encoder(
        await _run_ddb_read(
            ddb_get_index_trade_stats, idx_list, start_date=start_date, end_date=end_date, limit=limit or None
        )
    )


@app.post("/ddb/sync/{dataset}", summary="触发按需拉取并写入 DolphinDB（复用到服务长驻连接池）")
async def ddb_sync_dataset(
    request: Request,
    dataset: str,
    body: Annotated[dict[str, Any] | None, Body(description="同步参数 JSON")] = None,
):
    cfg = DdbConfig.from_env()
    td = _td(request)
    params = dict(body or {})
    params.setdefault("config", cfg)
    params.setdefault("td", td)
    key = dataset.strip().lower().replace("-", "_")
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
        raise HTTPException(404, f"未知同步数据集 {dataset!r}，可选：{sorted(runners)}")
    params.setdefault("show_progress", False) if "show_progress" in inspect.signature(fn).parameters else None
    res = await fn(**params)
    return jsonable_encoder({"dataset": key, "result": _dump(res)})


@app.get("/indicators", summary="批量 K线 + 技术指标（MACD/KDJ/RSI/BOLL/MA/EMA）")
async def indicators_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    indicators: str = Query("MACD", description="逗号分隔，如 MACD,KDJ,RSI"),
    period: str = Query("day"),
    count: int = Query(30, ge=1, le=1000),
    adjust: str = Query("none"),
    params: str | None = Query(None, description='自定义指标参数 JSON，如 {"MA":{"period":10}}'),
):
    symbol_list = _split_symbols(symbols)
    names = _parse_indicator_names(indicators)
    ind_params = _parse_indicator_params(params)
    sets = await _td(request).get_indicators(
        symbol_list,
        names,
        period=_period(period),
        count=count,
        adjust=_adjust(adjust),
        params=ind_params,
    )
    return jsonable_encoder([asdict(s) for s in sets])


@app.get("/indicators/{symbol}", summary="单标的 K线 + 技术指标（MACD/KDJ/RSI/BOLL/MA/EMA）")
async def indicators(
    request: Request,
    symbol: str,
    indicators: str = Query("MACD", description="逗号分隔，如 MACD,KDJ,RSI"),
    period: str = Query("day"),
    count: int = Query(30, ge=1, le=1000),
    adjust: str = Query("none"),
    params: str | None = Query(None, description='自定义指标参数 JSON，如 {"MA":{"period":10}}'),
):
    _check_symbol(symbol)
    names = _parse_indicator_names(indicators)
    ind_params = _parse_indicator_params(params)
    sets = await _td(request).get_indicators(
        symbol,
        names,
        period=_period(period),
        count=count,
        adjust=_adjust(adjust),
        params=ind_params,
    )
    return jsonable_encoder([asdict(s) for s in sets])


# ---------- 逐笔 / 分时 ----------

@app.get("/ticks", summary="批量逐笔成交（默认今日；date=YYYYMMDD 取历史）")
async def ticks_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    date: int | None = Query(None, description="历史日期 YYYYMMDD，默认今日"),
    start: int = Query(0, ge=0, description="起始偏移（从最新一笔往回数）"),
    count: int = Query(200, ge=0, le=50000, description="返回条数；0 = 取全量（最多 50 页）"),
    concurrency: int = Query(6, ge=1, le=32),
):
    symbol_list = _split_symbols(symbols)
    rows = await _td(request).get_ticks(
        symbol_list, date=date, start=start, count=(None if count == 0 else count), concurrency=concurrency
    )
    return jsonable_encoder([asdict(t) for t in rows])


@app.get("/ticks/{symbol}", summary="单标的逐笔成交（默认今日；date=YYYYMMDD 取历史）")
async def ticks(
    request: Request,
    symbol: str,
    date: int | None = Query(None, description="历史日期 YYYYMMDD，默认今日"),
    start: int = Query(0, ge=0, description="起始偏移（从最新一笔往回数）"),
    count: int = Query(200, ge=0, le=50000, description="返回条数；0 = 取全量（最多 50 页）"),
    concurrency: int = Query(6, ge=1, le=32),
):
    _check_symbol(symbol)
    rows = await _td(request).get_ticks(
        symbol, date=date, start=start, count=(None if count == 0 else count), concurrency=concurrency
    )
    return jsonable_encoder([asdict(t) for t in rows])


@app.get("/minutes", summary="批量分时（默认今日；date=YYYYMMDD 取历史；sampling=true 取缩略采样）")
async def minutes_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,usAAPL"),
    date: int | None = Query(None, description="历史日期 YYYYMMDD，默认今日"),
    sampling: bool = Query(False, description="是否取缩略采样（约 240 点价格）"),
    concurrency: int = Query(6, ge=1, le=32),
):
    symbol_list = _split_symbols(symbols)
    rows = await _td(request).get_minutes(
        symbol_list, date=date, sampling=sampling, concurrency=concurrency
    )
    return jsonable_encoder([_serialize_minute(m) for m in rows])


@app.get("/minutes/{symbol}", summary="单标的分时（默认今日；date=YYYYMMDD 取历史；sampling=true 取缩略采样）")
async def minutes(
    request: Request,
    symbol: str,
    date: int | None = Query(None, description="历史日期 YYYYMMDD，默认今日"),
    sampling: bool = Query(False, description="是否取缩略采样（约 240 点价格）"),
    concurrency: int = Query(6, ge=1, le=32),
):
    _check_symbol(symbol)
    rows = await _td(request).get_minutes(
        symbol, date=date, sampling=sampling, concurrency=concurrency
    )
    return jsonable_encoder([_serialize_minute(m) for m in rows])


# ---------- 基本面：除权 / 财务 / 涨跌停 / F10 ----------

@app.get("/xdxr", summary="批量除权除息历史（仅 A股）")
async def xdxr_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    rows = await _td(request).get_xdxr(_split_symbols(symbols))
    return jsonable_encoder([_serialize_xdxr(r) for r in rows])


@app.get("/xdxr/{symbol}", summary="单标的除权除息历史（仅 A股）")
async def xdxr(request: Request, symbol: str):
    _check_symbol(symbol)
    rows = await _td(request).get_xdxr(symbol)
    return jsonable_encoder([_serialize_xdxr(r) for r in rows])


@app.get("/finance", summary="批量财务快照（仅 A股，最新一期）")
async def finance_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    rows = await _td(request).get_finance(_split_symbols(symbols))
    return jsonable_encoder([asdict(r) for r in rows])


@app.get("/finance/{symbol}", summary="单标的财务快照（仅 A股，最新一期）")
async def finance(request: Request, symbol: str):
    _check_symbol(symbol)
    rows = await _td(request).get_finance(symbol)
    return jsonable_encoder([asdict(r) for r in rows])


@app.get("/price-limits/{symbol}", summary="涨跌停价（本地计算；缺省 pre_close 时自动取报价；仅 A股）")
async def price_limits(
    request: Request,
    symbol: str,
    name: str | None = Query(None, description="名称（含 ST 判断），如 'ST 某某'"),
    pre_close: float | None = Query(None, description="昨收价；缺省自动从报价获取"),
    listed_days: int = Query(9999, description="上市天数（新股规则用）"),
):
    sym = parse_symbol(symbol)
    if sym.is_ex:
        raise HTTPException(400, f"涨跌停价 仅支持 A股（深/沪/北），不支持扩展市场标的: {symbol}")
    td = _td(request)
    used_pre_close = pre_close
    if used_pre_close is None:
        qs = await td.get_quotes(symbol)
        if qs:
            used_pre_close = qs[0].pre_close
    up, down = await td.get_price_limits(
        symbol, name=name, pre_close=used_pre_close, listed_days=listed_days
    )
    return {
        "symbol": symbol,
        "pre_close": used_pre_close,
        "limit_up": up,
        "limit_down": down,
    }


@app.get("/f10/{symbol}", summary="F10 公司资料（仅 A股；不给 section 返回目录，缓存 1 天）")
async def f10(
    request: Request,
    symbol: str,
    section: str | None = Query(None, description="目录条目的 filename（如 600000.txt；配合 offset/length 定位正文）"),
    offset: int = Query(0, ge=0),
    length: int = Query(65535, ge=1),
):
    _check_symbol(symbol)
    result = await _td(request).get_f10(symbol, section, offset=offset, length=length)
    if isinstance(result, str):
        return {"symbol": symbol, "section": section, "content": result}
    return jsonable_encoder(_dump(result))


# ---------- 市场统计 / 异动 / 服务器信息 / K线偏移 ----------

@app.get("/market-stat", summary="沪深京涨跌家数/平停数/总成交（1.0 已修复 10× 计数口径）")
async def market_stat(request: Request):
    stat = await _td(request).get_market_stat()
    return _dump(stat)


@app.get("/unusual", summary="市场异动（仅 A股，缓存 60 秒）")
async def unusual(
    request: Request,
    market: str = Query("all", description="all/sz/sh"),
    start: int = Query(0, ge=0),
    count: int = Query(600, ge=1, le=600),
):
    if market not in {"all", "sz", "sh"}:
        raise HTTPException(400, "market 仅支持 all/sz/sh（异动只有 A股数据）")
    rows = await _td(request).get_unusual(market, start=start, count=count)
    return jsonable_encoder([asdict(u) for u in rows])


@app.get("/server-info", summary="服务器交易时段信息（当日/上一交易日/时段表）")
async def server_info(request: Request):
    return jsonable_encoder(asdict(await _td(request).get_server_info()))


@app.get("/kline-offset", summary="K线偏移信息（MAC 0x124A，返回总根数与本次返回数）")
async def kline_offset(
    request: Request,
    offset: int = Query(0, ge=0),
    count: int = Query(1, ge=1, le=128000),
):
    total, returned = await _td(request).get_kline_offset(offset=offset, count=count)
    return {"offset": offset, "count": count, "total": total, "returned": returned}


# ---------- 板块 & 指数成分成交汇总 ----------

@app.get("/boards", summary="板块列表（含领涨股信息，缓存 60 秒）")
async def boards(
    request: Request,
    kind: str = Query("all", description="all/industry/concept/style"),
    count: int = Query(10000, ge=1, le=10000),
):
    if kind not in _BOARD_KINDS:
        raise HTTPException(400, f"未知 kind={kind!r}，可选：{sorted(_BOARD_KINDS)}")
    rows = await _td(request).get_boards(kind, count=count)
    return jsonable_encoder([asdict(b) for b in rows])


@app.get("/board/members/{board}", summary="板块成分股报价（支持 sort_type 与自定义字段位 fields）")
async def board_members(
    request: Request,
    board: str,
    count: int = Query(50, ge=1, le=100000),
    sort_type: int = Query(0, ge=0),
    fields: str | None = Query(None, description="可选附加字段位，如 0x00,0x04,0x38"),
):
    bits = _parse_fields(fields)
    rows = await _td(request).get_board_members(
        board, count=count, sort_type=sort_type, fields=bits
    )
    return jsonable_encoder([asdict(q) for q in rows])


@app.get("/board/of", summary="批量个股所属板块（仅 A股）")
async def board_of_batch(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sz000001,sh600000"),
):
    rows = await _td(request).get_board_of(_split_symbols(symbols))
    return jsonable_encoder([asdict(b) for b in rows])


@app.get("/board/of/{symbol}", summary="单只个股所属板块（仅 A股）")
async def board_of(request: Request, symbol: str):
    _check_symbol(symbol)
    rows = await _td(request).get_board_of(symbol)
    return jsonable_encoder([asdict(b) for b in rows])


@app.get("/board/summary/{code}", summary="板块汇总（成分数/涨跌家数/主力净流入等）")
async def board_summary(request: Request, code: str):
    return await _td(request).get_board_summary(code)


@app.get("/board/ranking", summary="板块当日涨跌幅排行")
async def board_ranking(
    request: Request,
    kind: str = Query("industry", description="industry/concept/style"),
    top_n: int = Query(20, ge=1, le=100),
):
    if kind not in _BOARD_KINDS - {"all"}:
        raise HTTPException(400, f"未知 kind={kind!r}，可选：industry/concept/style")
    return await _td(request).get_board_ranking(kind, top_n=top_n)


@app.get("/board/change-ranking", summary="板块 N 日涨跌幅排行（基于板块指数K线）")
async def board_change_ranking(
    request: Request,
    kind: str = Query("industry", description="industry/concept/style"),
    days: int = Query(20, ge=1, le=250),
    top_n: int = Query(20, ge=1, le=100),
):
    if kind not in _BOARD_KINDS - {"all"}:
        raise HTTPException(400, f"未知 kind={kind!r}，可选：industry/concept/style")
    return await _td(request).get_board_change_ranking(kind, days=days, top_n=top_n)


@app.get("/index/members/{index}", summary="指数成分股报价（裸 6 位按指数语义解析，如 000300 / 000016）")
async def index_members(
    request: Request,
    index: str,
    count: int = Query(100000, ge=1, le=100000),
    fields: str | None = Query(None, description="可选附加字段位，如 0x00,0x04,0x38"),
):
    bits = _parse_fields(fields)
    rows = await _td(request).get_index_members(index, count=count, fields=bits)
    return jsonable_encoder([asdict(q) for q in rows])


@app.get("/index/trade-stats/{index}", summary="指数成分成交汇总（每分钟成交量与笔数累加）")
async def index_trade_stats(
    request: Request,
    index: str,
    date: int | None = Query(None, description="历史日期 YYYYMMDD，默认当日"),
    concurrency: int = Query(24, ge=1, le=64),
    batch_size: int = Query(50, ge=1, le=500),
    members: str | None = Query(None, description="可选自定义成分股列表（逗号分隔），跳过成分查询"),
    skip_errors: bool = Query(True),
    cumulative: bool = Query(False, description="是否附加截止每分钟的累计曲线 cumulative"),
):
    member_list = _split_symbols(members) if members else None
    st = await _td(request).get_index_trade_stats(
        index,
        date=date,
        concurrency=concurrency,
        batch_size=batch_size,
        members=member_list,
        skip_errors=skip_errors,
    )
    return jsonable_encoder(_serialize_index_stats(st, cumulative=cumulative))


@app.get("/index/trade-stats-multi/{index}", summary="多日批量指数成分成交汇总（成分只取一次）")
async def index_trade_stats_multi(
    request: Request,
    index: str,
    dates: str = Query(..., description="逗号分隔 YYYYMMDD（可用 today/none 表示当日），如 20261020,today"),
    concurrency: int = Query(24, ge=1, le=64),
    batch_size: int = Query(50, ge=1, le=500),
    skip_errors: bool = Query(True),
    cumulative: bool = Query(False),
):
    parsed_dates: list[int | None] = []
    for part in dates.split(","):
        tok = part.strip().lower()
        if not tok:
            continue
        if tok in {"today", "none", "null"}:
            parsed_dates.append(None)
        elif tok.isdigit() and len(tok) == 8:
            parsed_dates.append(int(tok))
        else:
            raise HTTPException(400, f"非法日期 {part!r}，应为 YYYYMMDD 或 today")
    if not parsed_dates:
        raise HTTPException(400, "dates 不能为空")
    stats = await _td(request).get_index_trade_stats_multi(
        index,
        parsed_dates,
        concurrency=concurrency,
        batch_size=batch_size,
        skip_errors=skip_errors,
    )
    return jsonable_encoder([_serialize_index_stats(s, cumulative=cumulative) for s in stats])


# ---------- 服务器文件：原始字节 / 板块定义 / 行业映射 / 财报 ----------

@app.get("/file/{name:path}", summary="下载服务器原始文件字节（block_*.dat / tdxhy.cfg / tdxfin/* / MAC 远程文件）")
async def raw_file(request: Request, name: str):
    clean = name.strip()
    if not clean or ".." in Path(clean).parts:
        raise HTTPException(400, f"非法文件名: {name!r}")
    data = await _td(request).get_file(clean)
    filename = Path(clean).name or "download.bin"
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/block/{filename}", summary="通达信板块定义文件（block_*.dat）")
async def block_parsed(request: Request, filename: str):
    # 防止任意文件名注入：只允许 block_ 前缀 + .dat 后缀
    if not (filename.startswith("block_") and filename.endswith(".dat")):
        raise HTTPException(400, "filename 必须是 block_*.dat（如 block_zs.dat）")
    rows = await _td(request).get_block_parsed(filename)
    return jsonable_encoder([asdict(b) for b in rows])


@app.get("/industry-map", summary="代码 → 通达信行业映射（可用 codes 过滤）")
async def industry_map(
    request: Request,
    codes: str | None = Query(None, description="逗号分隔的代码（如 600000,000001）；缺省取全表前 limit 条"),
    limit: int = Query(200, ge=1, le=5664),
):
    data = await _td(request).get_industry_map()
    if codes:
        wanted = [c.strip() for c in codes.split(",") if c.strip()]
        out = {c: asdict(data[c]) for c in wanted if c in data}
        return {"total": len(data), "returned": len(out), "items": out}
    keys = list(data)[:limit]
    return {
        "total": len(data),
        "returned": len(keys),
        "items": {k: asdict(data[k]) for k in keys},
    }


@app.get("/financial/list", summary="服务器财务文件列表（文件名/大小/日期）")
async def financial_list(request: Request):
    rows = await _td(request).get_financial_file_infos()
    return jsonable_encoder([asdict(f) for f in rows])


@app.get("/financial/records/{filename}", summary="解析财务文件（gpcw*.zip / gpcw*.dat）")
async def financial_records(
    request: Request,
    filename: str,
    code: str | None = Query(None, description="只返回指定股票代码的记录"),
    limit: int = Query(100, ge=0, description="返回条数上限，0 = 全部（约 5000 条）"),
):
    if not (filename.startswith("gpcw") and filename.endswith((".zip", ".dat"))):
        raise HTTPException(400, "filename 必须是 gpcw*.zip 或 gpcw*.dat（先调 /financial/list 获取）")
    rows = await _td(request).get_financial_records_parsed(filename)
    if code:
        rows = [r for r in rows if r.code == code]
    total = len(rows)
    items = rows if limit == 0 else rows[:limit]
    return jsonable_encoder({
        "filename": filename,
        "total": total,
        "returned": len(items),
        "items": [asdict(r) for r in items],
    })


# ---------- 1.0 新增导出：Parquet / Arrow / DataFrame ----------

@app.get("/export/quotes.parquet", summary="报价导出为 Parquet（Rust 原生写出，无需 pyarrow）")
async def export_quotes_parquet(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    fields: str | None = Query(None),
):
    td = _td(request)
    rows = await td.get_quotes(_split_symbols(symbols), fields=_parse_fields(fields))
    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp) / "quotes.parquet"
        await td.to_parquet(rows, dest)
        content = dest.read_bytes()
    return Response(
        content=content,
        media_type="application/vnd.apache.parquet",
        headers={"Content-Disposition": 'attachment; filename="quotes.parquet"'},
    )


@app.get("/export/kline.parquet", summary="K线导出为 Parquet（需要 pyarrow 可选依赖）")
async def export_kline_parquet(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    period: str = Query("day"),
    count: int = Query(30, ge=1, le=20000),
    adjust: str = Query("none"),
):
    td = _td(request)
    bars = await td.get_bars(
        _split_symbols(symbols), _period(period), count=count, adjust=_adjust(adjust)
    )
    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp) / "kline.parquet"
        await td.to_parquet(bars, dest)
        content = dest.read_bytes()
    return Response(
        content=content,
        media_type="application/vnd.apache.parquet",
        headers={"Content-Disposition": 'attachment; filename="kline.parquet"'},
    )


@app.get("/export/quotes.arrow", summary="报价导出为 Arrow IPC 流（需要 pyarrow 可选依赖）")
async def export_quotes_arrow(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
):
    td = _td(request)
    rows = await td.get_quotes(_split_symbols(symbols))
    table = await td.to_arrow(rows)
    import pyarrow as pa  # type: ignore[import-not-found]

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return Response(
        content=sink.getvalue().to_pybytes(),
        media_type="application/vnd.apache.arrow.stream",
        headers={"Content-Disposition": 'attachment; filename="quotes.arrow"'},
    )


@app.get("/export/kline.arrow", summary="K线导出为 Arrow IPC 流（需要 pyarrow 可选依赖）")
async def export_kline_arrow(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    period: str = Query("day"),
    count: int = Query(30, ge=1, le=20000),
    adjust: str = Query("none"),
):
    td = _td(request)
    bars = await td.get_bars(
        _split_symbols(symbols), _period(period), count=count, adjust=_adjust(adjust)
    )
    table = await td.to_arrow(bars)
    import pyarrow as pa  # type: ignore[import-not-found]

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return Response(
        content=sink.getvalue().to_pybytes(),
        media_type="application/vnd.apache.arrow.stream",
        headers={"Content-Disposition": 'attachment; filename="kline.arrow"'},
    )


@app.get("/frames/kline", summary="K线经 DataFrame 列计划转换（polars / pandas）")
async def frames_kline(
    request: Request,
    symbols: str = Query(..., description="逗号分隔，如 sh600000,sz000001"),
    period: str = Query("day"),
    count: int = Query(30, ge=1, le=5000),
    adjust: str = Query("none"),
    backend: str = Query("polars", description="polars 或 pandas"),
):
    if backend not in BACKENDS:
        raise HTTPException(400, f"未知 backend={backend!r}，可选：{BACKENDS}")
    bars = await _td(request).get_bars(
        _split_symbols(symbols), _period(period), count=count, adjust=_adjust(adjust)
    )
    frame = to_frame(bars, backend=backend)
    if backend == "polars":
        columns = list(frame.columns)
        rows = frame.to_dicts()
    else:
        columns = list(frame.columns)
        rows = [
            {k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in r.items()}
            for r in frame.to_dict(orient="records")
        ]
    return jsonable_encoder({
        "backend": backend,
        "columns": columns,
        "row_count": len(rows),
        "rows": rows,
    })


# ---------- 1.0 新增基础协议层：pytdxdata.raw（41 Cmd 1:1 直通） ----------

@app.get("/raw/commands", summary="列出全部 41 个 raw.TdxSession 协议直通命令")
async def raw_commands():
    return {
        "total": len(raw.COMMANDS),
        "commands": [asdict(spec) for spec in raw.COMMANDS.values()],
    }


def _coerce_raw_kwargs(method: str, payload: dict[str, Any]) -> dict[str, Any]:
    """把 HTTP JSON 参数转成 TdxSession 方法所需的 Python 原生参数类型。"""
    kwargs = dict(payload)
    if "stocks" in kwargs and isinstance(kwargs["stocks"], list):
        try:
            kwargs["stocks"] = [(int(item[0]), str(item[1])) for item in kwargs["stocks"]]
        except (TypeError, IndexError, ValueError) as exc:
            raise HTTPException(400, f"stocks 参数格式应为 [[market, code], ...]: {exc}") from exc
    if "period" in kwargs and isinstance(kwargs["period"], (int, str)):
        if isinstance(kwargs["period"], str) and kwargs["period"] in _PERIODS:
            kwargs["period"] = _PERIODS[kwargs["period"]]
        else:
            kwargs["period"] = KlinePeriod(int(kwargs["period"]))
    if "category" in kwargs and method == "get_security_bars" and isinstance(kwargs["category"], (int, str)):
        if isinstance(kwargs["category"], str) and kwargs["category"] in _PERIODS:
            kwargs["category"] = _PERIODS[kwargs["category"]]
        else:
            kwargs["category"] = KlinePeriod(int(kwargs["category"]))
    if "adjust" in kwargs and isinstance(kwargs["adjust"], (int, str)):
        if isinstance(kwargs["adjust"], str) and kwargs["adjust"] in _ADJUSTS:
            kwargs["adjust"] = _ADJUSTS[kwargs["adjust"]]
        else:
            kwargs["adjust"] = Adjust(int(kwargs["adjust"]))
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
    raise HTTPException(400, f"未知通道: {channel!r}")


@app.post("/raw/{method}", summary="直通执行任意 raw.TdxSession 命令（无缓存/无重试/无聚合）")
async def raw_execute(
    method: str,
    body: Annotated[
        dict[str, Any] | None,
        Body(description='命令参数 JSON，如 {"market": 1, "code": "600000"}'),
    ] = None,
    host: str | None = Query(None, description="可选覆盖目标主机 IP"),
    port: int | None = Query(None, description="可选覆盖目标端口"),
    ex_handshake: str | None = Query(None, description="EX 通道握手方式（login/setup）"),
    timeout: float = Query(5.0, ge=0.5, le=60.0),
):
    spec = raw.COMMANDS.get(method)
    if spec is None:
        raise HTTPException(404, f"未知 raw 命令 {method!r}，请先调 GET /raw/commands 查看全部 41 个命令")

    kwargs = _coerce_raw_kwargs(method, body or {})
    fn = getattr(raw.TdxSession, method)
    try:
        inspect.signature(fn).bind(None, **kwargs)
    except TypeError as exc:
        raise HTTPException(400, f"{method}{spec.signature} 参数错误: {exc}") from exc

    async with await _open_raw_session(
        spec.channel, host=host, port=port, ex_handshake=ex_handshake, timeout=timeout
    ) as session:
        result = await getattr(session, method)(**kwargs)

    return jsonable_encoder({
        "method": method,
        "command": spec.qualname,
        "channel": spec.channel,
        "result": _dump(result),
    })
