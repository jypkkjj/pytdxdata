"""高频流水与日频市场数据 DolphinDB 存盘与读取（逐笔、集合竞价、分时、资金流、快照、异动、指数成交统计）。"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence
from datetime import date, datetime, timedelta
from typing import Any

import pandas as pd

from pytdxdata import TdxData
from pytdxdata.models import (
    AuctionItem,
    CapitalFlow,
    ExMarket,
    IndexTradeStats,
    MinuteBar,
    SymbolSnapshot,
    TransactionRecord,
    UnusualItem,
)
from pytdxdata.symbols import format_symbol, parse_symbol

from ._helpers import (
    ExtraSyncStats,
    append_dataframe,
    cn_only_symbols,
    date_to_ymd,
    ddb_date_literal,
    delete_by_where,
    parse_trade_date,
    query_extra_table,
    resolve_trade_date,
    run_async,
    sql_string_list,
    tdx_client,
)
from ._progress import ProgressBar
from .config import (
    AUCTION_COLUMNS,
    CAPITAL_FLOW_COLUMNS,
    INDEX_TRADE_STAT_COLUMNS,
    MINUTES_COLUMNS,
    SNAPSHOT_COLUMNS,
    TICKS_COLUMNS,
    UNUSUAL_COLUMNS,
    DdbConfig,
    vol_unit_multiplier,
)
from .schema import ddb_session, ensure_extra_table
from .universe import resolve_target_symbols

_US_SPLIT_HOUR = 12


def _combine_time(trade_day: date, time_text: str, *, is_us: bool = False) -> datetime:
    parts = [int(p) for p in str(time_text or "00:00:00").strip().split(":")]
    hh = parts[0] if len(parts) > 0 else 0
    mm = parts[1] if len(parts) > 1 else 0
    ss = parts[2] if len(parts) > 2 else 0
    day = trade_day + timedelta(days=1) if (is_us and hh < _US_SPLIT_HOUR) else trade_day
    return datetime(day.year, day.month, day.day, hh % 24, mm % 60, ss % 60)  # noqa: DTZ001


def _empty_df_with_cols(cols: Sequence[str], dtypes: dict[str, str]) -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype=dtypes.get(c, "object")) for c in cols})


# --------------------------------------------------------------------------- #
# 1. 逐笔成交 (get_ticks -> dfs://tdx_tick.ticks)
# --------------------------------------------------------------------------- #


def _empty_ticks_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        TICKS_COLUMNS,
        {
            "price": "float64",
            "vol": "float64",
            "trade_count": "int32",
            "bs_flag": "int32",
            "trade_count_available": "bool",
            "zengcang": "float64",
            "momentum": "float64",
            "datetime": "datetime64[ns]",
            "trading_date": "datetime64[ns]",
        },
    )


def _ticks_to_df(
    rows: Sequence[TransactionRecord] | Any,
    trade_day: date,
    *,
    normalize_vol: bool = False,
) -> pd.DataFrame:
    items: list[TransactionRecord] = list(rows or [])
    if not items:
        return _empty_ticks_df()
    dts: list[datetime] = []
    mults: list[float] = []
    for it in items:
        is_us = int(it.market) == int(ExMarket.US_STOCK)
        dts.append(_combine_time(trade_day, it.time, is_us=is_us))
        sym_txt = it.symbol or format_symbol(it.market, it.code)
        mults.append(vol_unit_multiplier(sym_txt) if normalize_vol else 1.0)
    td_ts = pd.Timestamp(trade_day)
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
            "code": [str(it.code).strip() for it in items],
            "price": [float(it.price) for it in items],
            "vol": [float(it.vol) * m for it, m in zip(items, mults)],
            "trade_count": [int(it.trade_count) for it in items],
            "bs_flag": [int(it.bs_flag) for it in items],
            "trade_count_available": [bool(getattr(it, "trade_count_available", True)) for it in items],
            "zengcang": [float((it.fields or {}).get("zengcang", 0.0) or 0.0) for it in items],
            "momentum": [float((it.fields or {}).get("momentum", 0.0) or 0.0) for it in items],
            "time": [str(it.time).strip() for it in items],
            "datetime": pd.to_datetime(dts),
            "trading_date": td_ts,
        },
        columns=list(TICKS_COLUMNS),
    )
    return df[df["symbol"].ne("")].reset_index(drop=True)


async def async_save_ticks(
    *,
    symbols: str | Sequence[str] | None = None,
    data_types: str | Sequence[str] = ("stock",),
    markets: str | Sequence[str] | None = None,
    other_codes: Sequence[str] | None = None,
    date: str | date | datetime | int | None = None,
    start: int = 0,
    count: int | None = None,
    normalize_vol: bool = False,
    batch_size: int = 50,
    concurrency: int = 12,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """拉取逐笔成交 ``get_ticks`` 并按 ``(symbol, trading_date)`` 幂等写入 ``dfs://tdx_tick.ticks``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    rows_written = 0
    failures: dict[str, str] = {}

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "ticks", cfg)[:2]
            if ensure_tables
            else (cfg.tick_db, cfg.ticks_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            ymd = date_to_ymd(trade_day) if date is not None else None
            targets = await resolve_target_symbols(
                data_types,
                other_codes=other_codes,
                cfg=cfg,
                client=client,
                conn=conn,
                from_ddb_universe=from_ddb_universe,
                show_progress=show_progress,
                markets=markets,
                symbols=symbols,
            )
            pbar = ProgressBar("ticks", len(targets), enabled=show_progress, unit="行")
            sem = asyncio.Semaphore(max(1, concurrency))
            step = max(1, batch_size)
            for pos in range(0, len(targets), step):
                chunk = targets[pos : pos + step]

                async def fetch_one(sym: str) -> pd.DataFrame | None:
                    async with sem:
                        try:
                            raw = await client.get_ticks(
                                sym, date=ymd, start=start, count=count, concurrency=1
                            )
                            return _ticks_to_df(raw, trade_day, normalize_vol=normalize_vol)
                        except Exception as exc:  # noqa: BLE001
                            failures[sym] = str(exc)
                            return None

                got = await asyncio.gather(*(fetch_one(s) for s in chunk))
                frames = [f for f in got if f is not None and not f.empty]
                written = 0
                if frames:
                    merged = pd.concat(frames, ignore_index=True)
                    delete_by_where(
                        conn,
                        db_path,
                        tbl,
                        f"trading_date = {ddb_date_literal(trade_day)} "
                        f"and symbol in {sql_string_list(chunk)}",
                    )
                    written = append_dataframe(conn, db_path, tbl, merged)
                    rows_written += written
                pbar.advance(len(chunk), rows=written, failed=len(failures))
            pbar.finish()

    return ExtraSyncStats(
        dataset="ticks",
        db_path=db_path,
        table_name=tbl,
        target_count=len(targets),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_ticks(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_ticks`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_ticks(**kwargs), has_external_td=has_td)


def get_ticks(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    normalize_vol: bool = False,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``ticks`` 表读取逐笔成交数据。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        df = query_extra_table(
            conn,
            cfg.tick_db,
            cfg.ticks_table,
            _empty_ticks_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "datetime"),
            limit=limit,
        )
    if normalize_vol and not df.empty:
        df = df.copy()
        df["vol"] = df["vol"] * df["symbol"].map(vol_unit_multiplier)
    return df


# --------------------------------------------------------------------------- #
# 2. 集合竞价 (get_auction -> dfs://tdx_tick.auction)
# --------------------------------------------------------------------------- #


def _empty_auction_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        AUCTION_COLUMNS,
        {
            "price": "float64",
            "matched": "int64",
            "unmatched": "int64",
            "datetime": "datetime64[ns]",
            "trading_date": "datetime64[ns]",
        },
    )


def _auction_to_df(rows: Sequence[AuctionItem] | Any, trade_day: date) -> pd.DataFrame:
    items: list[AuctionItem] = list(rows or [])
    if not items:
        return _empty_auction_df()
    td_ts = pd.Timestamp(trade_day)
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol).strip() for it in items],
            "code": [parse_symbol(it.symbol).code if it.symbol else "" for it in items],
            "time": [str(it.time).strip() for it in items],
            "price": [float(it.price) for it in items],
            "matched": [int(it.matched) for it in items],
            "unmatched": [int(it.unmatched) for it in items],
            "datetime": pd.to_datetime([_combine_time(trade_day, it.time) for it in items]),
            "trading_date": td_ts,
        },
        columns=list(AUCTION_COLUMNS),
    )
    return df[df["symbol"].ne("")].reset_index(drop=True)


async def async_save_auction(
    *,
    symbols: str | Sequence[str] | None = None,
    data_types: str | Sequence[str] = ("stock",),
    date: str | date | datetime | int | None = None,
    batch_size: int = 200,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """拉取集合竞价 ``get_auction`` 并写入 ``dfs://tdx_tick.auction``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    rows_written = 0
    failures: dict[str, str] = {}

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "auction", cfg)[:2]
            if ensure_tables
            else (cfg.tick_db, cfg.auction_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            raw_targets = await resolve_target_symbols(
                data_types,
                other_codes=None,
                cfg=cfg,
                client=client,
                conn=conn,
                from_ddb_universe=from_ddb_universe,
                show_progress=show_progress,
                symbols=symbols,
            )
            targets = cn_only_symbols(raw_targets)
            pbar = ProgressBar("auction", len(targets), enabled=show_progress, unit="行")
            step = max(1, batch_size)
            for pos in range(0, len(targets), step):
                chunk = targets[pos : pos + step]
                try:
                    raw = await client.get_auction(chunk)
                    df = _auction_to_df(raw, trade_day)
                except Exception as exc:  # noqa: BLE001
                    failures[f"batch@{pos}"] = str(exc)
                    df = _empty_auction_df()
                written = 0
                if not df.empty:
                    delete_by_where(
                        conn,
                        db_path,
                        tbl,
                        f"trading_date = {ddb_date_literal(trade_day)} "
                        f"and symbol in {sql_string_list(chunk)}",
                    )
                    written = append_dataframe(conn, db_path, tbl, df)
                    rows_written += written
                pbar.advance(len(chunk), rows=written)
            pbar.finish()

    return ExtraSyncStats(
        dataset="auction",
        db_path=db_path,
        table_name=tbl,
        target_count=len(targets),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_auction(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_auction`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_auction(**kwargs), has_external_td=has_td)


def get_auction(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``auction`` 表读取集合竞价明细。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.tick_db,
            cfg.auction_table,
            _empty_auction_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "datetime"),
            limit=limit,
        )


# --------------------------------------------------------------------------- #
# 3. 分时图 (get_minutes -> dfs://tdx_min.minutes)
# --------------------------------------------------------------------------- #


def _empty_minutes_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        MINUTES_COLUMNS,
        {
            "price": "float64",
            "vol": "float64",
            "avg_price": "float64",
            "momentum": "float64",
            "datetime": "datetime64[ns]",
            "trading_date": "datetime64[ns]",
        },
    )


def _minutes_to_df(rows: Sequence[MinuteBar] | Any) -> pd.DataFrame:
    items: list[MinuteBar] = list(rows or [])
    if not items:
        return _empty_minutes_df()
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
            "code": [str(it.code).strip() for it in items],
            "price": [float(it.price) for it in items],
            "vol": [float(it.vol) for it in items],
            "avg_price": [float(it.avg_price) for it in items],
            "momentum": [float((it.fields or {}).get("momentum", 0.0) or 0.0) for it in items],
            "datetime": pd.to_datetime([it.datetime for it in items]),
            "trading_date": pd.to_datetime([it.trading_date for it in items], format="%Y-%m-%d"),
        },
        columns=list(MINUTES_COLUMNS),
    )
    return df[df["symbol"].ne("")].drop_duplicates(subset=["symbol", "datetime"], keep="last").reset_index(drop=True)


async def async_save_minutes(
    *,
    symbols: str | Sequence[str] | None = None,
    data_types: str | Sequence[str] = ("stock",),
    markets: str | Sequence[str] | None = None,
    other_codes: Sequence[str] | None = None,
    date: str | date | datetime | int | None = None,
    batch_size: int = 100,
    concurrency: int = 12,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """拉取分时数据 ``get_minutes`` 并写入 ``dfs://tdx_min.minutes``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    rows_written = 0
    failures: dict[str, str] = {}
    ymd = date_to_ymd(parse_trade_date(date)) if date is not None else None

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "minutes", cfg)[:2]
            if ensure_tables
            else (cfg.min_db, cfg.minutes_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            targets = await resolve_target_symbols(
                data_types,
                other_codes=other_codes,
                cfg=cfg,
                client=client,
                conn=conn,
                from_ddb_universe=from_ddb_universe,
                show_progress=show_progress,
                markets=markets,
                symbols=symbols,
            )
            pbar = ProgressBar("minutes", len(targets), enabled=show_progress, unit="行")
            step = max(1, batch_size)
            for pos in range(0, len(targets), step):
                chunk = targets[pos : pos + step]
                try:
                    raw = await client.get_minutes(chunk, date=ymd, concurrency=concurrency)
                    df = _minutes_to_df(raw)
                except Exception as exc:  # noqa: BLE001
                    failures[f"batch@{pos}"] = str(exc)
                    df = _empty_minutes_df()
                written = append_dataframe(conn, db_path, tbl, df) if not df.empty else 0
                rows_written += written
                pbar.advance(len(chunk), rows=written)
            pbar.finish()

    return ExtraSyncStats(
        dataset="minutes",
        db_path=db_path,
        table_name=tbl,
        target_count=len(targets),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_minutes(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_minutes`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_minutes(**kwargs), has_external_td=has_td)


def get_minutes(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``minutes`` 表读取分时曲线数据。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.min_db,
            cfg.minutes_table,
            _empty_minutes_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "datetime"),
            limit=limit,
        )


# --------------------------------------------------------------------------- #
# 4. 资金流向 & 日频快照 (get_capital_flow / get_snapshot -> dfs://tdx_day)
# --------------------------------------------------------------------------- #


def _empty_capital_flow_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        CAPITAL_FLOW_COLUMNS,
        {
            **{
                c: "float64"
                for c in (
                    "main_buy", "main_sell", "retail_buy", "retail_sell",
                    "buy5", "sell5", "big5", "mid5",
                )
            },
            "trading_date": "datetime64[ns]",
        },
    )


def _capital_flow_to_df(rows: Sequence[CapitalFlow] | Any, trade_day: date) -> pd.DataFrame:
    items: list[CapitalFlow] = list(rows or [])
    if not items:
        return _empty_capital_flow_df()
    td_ts = pd.Timestamp(trade_day)
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
            "code": [str(it.code).strip() for it in items],
            "main_buy": [float(it.main_buy) for it in items],
            "main_sell": [float(it.main_sell) for it in items],
            "retail_buy": [float(it.retail_buy) for it in items],
            "retail_sell": [float(it.retail_sell) for it in items],
            "buy5": [float(it.buy5) for it in items],
            "sell5": [float(it.sell5) for it in items],
            "big5": [float(it.big5) for it in items],
            "mid5": [float(it.mid5) for it in items],
            "trading_date": td_ts,
        },
        columns=list(CAPITAL_FLOW_COLUMNS),
    )
    return df[df["symbol"].ne("")].drop_duplicates(subset=["symbol", "trading_date"], keep="last").reset_index(drop=True)


async def _sync_cn_daily_dataset(
    *,
    dataset: str,
    table_key: str,
    empty_factory: Callable[[], pd.DataFrame],
    fetch_fn: Callable[[TdxData, list[str], date], Any],
    symbols: str | Sequence[str] | None,
    data_types: str | Sequence[str],
    date: str | date | datetime | int | None,
    batch_size: int,
    config: DdbConfig | None,
    td: TdxData | None,
    session: Any | None,
    ensure_tables: bool,
    from_ddb_universe: bool,
    use_cache: bool,
    show_progress: bool,
) -> ExtraSyncStats:
    """A 股日频截面（资金流向 / 特征快照 / 财务快照）共享同步模板。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    rows_written = 0
    failures: dict[str, str] = {}

    with ddb_session(cfg, session) as conn:
        db_path, tbl = ensure_extra_table(conn, table_key, cfg)[:2] if ensure_tables else (
            cfg.meta_db if table_key == "finance_snapshot" else cfg.day_db,
            getattr(cfg, f"{table_key}_table"),
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            raw_targets = await resolve_target_symbols(
                data_types,
                other_codes=None,
                cfg=cfg,
                client=client,
                conn=conn,
                from_ddb_universe=from_ddb_universe,
                show_progress=show_progress,
                symbols=symbols,
            )
            targets = cn_only_symbols(raw_targets)
            pbar = ProgressBar(dataset, len(targets), enabled=show_progress, unit="行")
            step = max(1, batch_size)
            for pos in range(0, len(targets), step):
                chunk = targets[pos : pos + step]
                try:
                    df = await fetch_fn(client, chunk, trade_day)
                except Exception as exc:  # noqa: BLE001
                    failures[f"batch@{pos}"] = str(exc)
                    df = empty_factory()
                written = 0
                if not df.empty:
                    if table_key == "finance_snapshot":
                        delete_by_where(
                            conn,
                            db_path,
                            tbl,
                            f"trading_date = {ddb_date_literal(trade_day)} "
                            f"and symbol in {sql_string_list(chunk)}",
                        )
                    written = append_dataframe(conn, db_path, tbl, df)
                    rows_written += written
                pbar.advance(len(chunk), rows=written)
            pbar.finish()

    return ExtraSyncStats(
        dataset=dataset,
        db_path=db_path,
        table_name=tbl,
        target_count=len(targets),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


async def async_save_capital_flow(
    *,
    symbols: str | Sequence[str] | None = None,
    data_types: str | Sequence[str] = ("stock",),
    date: str | date | datetime | int | None = None,
    batch_size: int = 200,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """拉取当日个股资金流向 ``get_capital_flow`` 并写入 ``dfs://tdx_day.capital_flow``。"""
    return await _sync_cn_daily_dataset(
        dataset="capital_flow",
        table_key="capital_flow",
        empty_factory=_empty_capital_flow_df,
        fetch_fn=lambda c, chunk, td_day: _fetch_capital_flow_df(c, chunk, td_day),
        symbols=symbols,
        data_types=data_types,
        date=date,
        batch_size=batch_size,
        config=config,
        td=td,
        session=session,
        ensure_tables=ensure_tables,
        from_ddb_universe=from_ddb_universe,
        use_cache=use_cache,
        show_progress=show_progress,
    )


async def _fetch_capital_flow_df(client: TdxData, chunk: list[str], td_day: date) -> pd.DataFrame:
    return _capital_flow_to_df(await client.get_capital_flow(chunk), td_day)


def save_capital_flow(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_capital_flow`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_capital_flow(**kwargs), has_external_td=has_td)


def get_capital_flow(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``capital_flow`` 表读取历史资金流向。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.day_db,
            cfg.capital_flow_table,
            _empty_capital_flow_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "trading_date"),
            limit=limit,
        )


def _empty_snapshot_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        SNAPSHOT_COLUMNS,
        {
            "date_int": "int32",
            "time_int": "int32",
            "activity": "int32",
            **{c: "float64" for c in ("pre_close", "open", "high", "low", "close", "vol", "amount", "turnover", "avg_price")},
            "trading_date": "datetime64[ns]",
        },
    )


def _snapshot_to_df(rows: Sequence[SymbolSnapshot] | Any, fallback_day: date) -> pd.DataFrame:
    items: list[SymbolSnapshot] = list(rows or [])
    if not items:
        return _empty_snapshot_df()
    t_dates: list[pd.Timestamp] = []
    for it in items:
        d_int = int(getattr(it, "date", 0) or 0)
        d = parse_trade_date(d_int) if 19900101 <= d_int <= 20991231 else fallback_day
        t_dates.append(pd.Timestamp(d))
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
            "code": [str(it.code).strip() for it in items],
            "name": [str(it.name or "").strip() for it in items],
            "date_int": [int(it.date) for it in items],
            "time_int": [int(it.time) for it in items],
            "activity": [int(it.activity) for it in items],
            "pre_close": [float(it.pre_close) for it in items],
            "open": [float(it.open) for it in items],
            "high": [float(it.high) for it in items],
            "low": [float(it.low) for it in items],
            "close": [float(it.close) for it in items],
            "vol": [float(it.vol) for it in items],
            "amount": [float(it.amount) for it in items],
            "turnover": [float(it.turnover) for it in items],
            "avg_price": [float(it.avg_price) for it in items],
            "trading_date": t_dates,
        },
        columns=list(SNAPSHOT_COLUMNS),
    )
    return df[df["symbol"].ne("")].drop_duplicates(subset=["symbol", "trading_date"], keep="last").reset_index(drop=True)


async def _fetch_snapshot_df(client: TdxData, chunk: list[str], td_day: date) -> pd.DataFrame:
    return _snapshot_to_df(await client.get_snapshot(chunk), td_day)


async def async_save_daily_snapshot(
    *,
    symbols: str | Sequence[str] | None = None,
    data_types: str | Sequence[str] = ("stock",),
    date: str | date | datetime | int | None = None,
    batch_size: int = 200,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """拉取个股特征快照 ``get_snapshot``（含换手率 ``turnover``）并写入 ``dfs://tdx_day.daily_snapshot``。"""
    return await _sync_cn_daily_dataset(
        dataset="daily_snapshot",
        table_key="daily_snapshot",
        empty_factory=_empty_snapshot_df,
        fetch_fn=_fetch_snapshot_df,
        symbols=symbols,
        data_types=data_types,
        date=date,
        batch_size=batch_size,
        config=config,
        td=td,
        session=session,
        ensure_tables=ensure_tables,
        from_ddb_universe=from_ddb_universe,
        use_cache=use_cache,
        show_progress=show_progress,
    )


def save_daily_snapshot(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_daily_snapshot`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_daily_snapshot(**kwargs), has_external_td=has_td)


def get_daily_snapshot(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``daily_snapshot`` 表读取个股日频快照（含换手率 ``turnover``）。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.day_db,
            cfg.daily_snapshot_table,
            _empty_snapshot_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "trading_date"),
            limit=limit,
        )


# --------------------------------------------------------------------------- #
# 5. 市场异动 (get_unusual -> dfs://tdx_day.unusual_events)
# --------------------------------------------------------------------------- #


def _empty_unusual_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        UNUSUAL_COLUMNS,
        {
            "market": "int32",
            "event_type": "int32",
            "value": "float64",
            "datetime": "datetime64[ns]",
            "trading_date": "datetime64[ns]",
        },
    )


def _unusual_to_df(rows: Sequence[UnusualItem] | Any, trade_day: date) -> pd.DataFrame:
    items: list[UnusualItem] = list(rows or [])
    if not items:
        return _empty_unusual_df()
    td_ts = pd.Timestamp(trade_day)
    df = pd.DataFrame(
        {
            "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
            "market": [int(it.market) for it in items],
            "code": [str(it.code).strip() for it in items],
            "name": [str(it.name or "").strip() for it in items],
            "event_type": [int(it.type) for it in items],
            "desc": [str(it.desc or "").strip() for it in items],
            "value": [float(it.value) for it in items],
            "time": [str(it.time).strip() for it in items],
            "datetime": pd.to_datetime([_combine_time(trade_day, it.time) for it in items]),
            "trading_date": td_ts,
        },
        columns=list(UNUSUAL_COLUMNS),
    )
    return df[df["symbol"].ne("")].reset_index(drop=True)


async def async_save_unusual(
    market: str = "all",
    *,
    start: int = 0,
    count: int = 600,
    date: str | date | datetime | int | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """拉取市场异动 ``get_unusual`` 并按交易日幂等写入 ``dfs://tdx_day.unusual_events``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "unusual_events", cfg)[:2]
            if ensure_tables
            else (cfg.day_db, cfg.unusual_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            rows = await client.get_unusual(market=market, start=start, count=count)
            df = _unusual_to_df(rows, trade_day)
            written = 0
            if not df.empty:
                delete_by_where(conn, db_path, tbl, f"trading_date = {ddb_date_literal(trade_day)}")
                written = append_dataframe(conn, db_path, tbl, df)

    return ExtraSyncStats(
        dataset="unusual_events",
        db_path=db_path,
        table_name=tbl,
        target_count=len(df),
        rows_written=written,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_unusual(*args: Any, **kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_unusual`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_unusual(*args, **kwargs), has_external_td=has_td)


def get_unusual(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``unusual_events`` 表读取市场异动事件。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.day_db,
            cfg.unusual_table,
            _empty_unusual_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("trading_date", "datetime"),
            limit=limit,
        )


# --------------------------------------------------------------------------- #
# 6. 指数成分分钟笔数汇总 (get_index_trade_stats -> dfs://tdx_min.index_trade_stats)
# --------------------------------------------------------------------------- #


def _empty_index_trade_stats_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        INDEX_TRADE_STAT_COLUMNS,
        {
            "volume": "float64",
            "trade_count": "int32",
            "amount": "float64",
            "member_count": "int32",
            "active_members": "int32",
            "trade_count_members": "int32",
            "datetime": "datetime64[ns]",
            "trading_date": "datetime64[ns]",
        },
    )


def _index_stats_to_df(stat: IndexTradeStats, trade_day: date) -> pd.DataFrame:
    if not stat.minutes:
        return _empty_index_trade_stats_df()
    td_ts = pd.Timestamp(trade_day)
    df = pd.DataFrame(
        {
            "symbol": [stat.index] * len(stat.minutes),
            "time": [str(m.time).strip() for m in stat.minutes],
            "volume": [float(m.volume) for m in stat.minutes],
            "trade_count": [int(m.trade_count) for m in stat.minutes],
            "amount": [float(m.amount) for m in stat.minutes],
            "member_count": [int(stat.member_count)] * len(stat.minutes),
            "active_members": [int(stat.active_members)] * len(stat.minutes),
            "trade_count_members": [int(stat.trade_count_members)] * len(stat.minutes),
            "datetime": pd.to_datetime([_combine_time(trade_day, m.time) for m in stat.minutes]),
            "trading_date": td_ts,
        },
        columns=list(INDEX_TRADE_STAT_COLUMNS),
    )
    return df


async def async_save_index_trade_stats(
    indexes: str | Sequence[str] = ("sh000016", "sh000300", "sh000905", "sh000852"),
    *,
    date: str | date | datetime | int | None = None,
    concurrency: int = 24,
    batch_size: int = 50,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """汇总指数成分逐笔成交笔数曲线并写入 ``dfs://tdx_min.index_trade_stats``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    idx_list = [indexes] if isinstance(indexes, str) else list(indexes)
    rows_written = 0
    failures: dict[str, str] = {}

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "index_trade_stats", cfg)[:2]
            if ensure_tables
            else (cfg.min_db, cfg.index_trade_stats_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            ymd = date_to_ymd(trade_day) if date is not None else None
            for idx in idx_list:
                try:
                    stat = await client.get_index_trade_stats(
                        idx, date=ymd, concurrency=concurrency, batch_size=batch_size
                    )
                    df = _index_stats_to_df(stat, trade_day)
                    if not df.empty:
                        rows_written += append_dataframe(conn, db_path, tbl, df)
                except Exception as exc:  # noqa: BLE001
                    failures[str(idx)] = str(exc)

    return ExtraSyncStats(
        dataset="index_trade_stats",
        db_path=db_path,
        table_name=tbl,
        target_count=len(idx_list),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_index_trade_stats(*args: Any, **kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_index_trade_stats`。"""
    has_td = kwargs.get("td") is not None
    return run_async(
        lambda: async_save_index_trade_stats(*args, **kwargs), has_external_td=has_td
    )


def get_index_trade_stats(
    indexes: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``index_trade_stats`` 表读取指数成分分钟笔数统计。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.min_db,
            cfg.index_trade_stats_table,
            _empty_index_trade_stats_df,
            symbols=indexes,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "datetime"),
            limit=limit,
        )


__all__ = [
    "async_save_auction",
    "async_save_capital_flow",
    "async_save_daily_snapshot",
    "async_save_index_trade_stats",
    "async_save_minutes",
    "async_save_ticks",
    "async_save_unusual",
    "get_auction",
    "get_capital_flow",
    "get_daily_snapshot",
    "get_index_trade_stats",
    "get_minutes",
    "get_ticks",
    "get_unusual",
    "save_auction",
    "save_capital_flow",
    "save_daily_snapshot",
    "save_index_trade_stats",
    "save_minutes",
    "save_ticks",
    "save_unusual",
]
