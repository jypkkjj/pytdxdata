"""get_bars 历史/增量 K 线下载与 DolphinDB 分周期落盘。"""
from __future__ import annotations

import asyncio
import logging
import sys
import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Literal

import pandas as pd

from pytdxdata import Adjust, KlinePeriod, TdxData
from pytdxdata.models import SecurityBar

from ._helpers import (
    append_dataframe,
    run_async,
    tdx_client,
    to_pandas_frame,
)
from ._progress import ProgressBar, format_duration
from .config import (
    DAY_BAR_COLUMNS,
    FULL_MAX_BARS,
    FUT_DAY_BAR_COLUMNS,
    FUT_MIN_BAR_COLUMNS,
    MIN_BAR_COLUMNS,
    DdbConfig,
    futures_table_name,
    is_derivative_symbol,
    is_minute_period,
    parse_adjust,
    parse_period,
    vol_unit_multiplier,
)
from .schema import (
    _ddb_quote,
    ddb_session,
    ensure_futures_period_table,
    ensure_period_table,
)
from .universe import resolve_target_symbols

log = logging.getLogger(__name__)

_BULK_THRESHOLD = 16
_MIN_DAY_TS = pd.Timestamp("1991-01-01")
_MIN_MIN_TS = pd.Timestamp("2005-01-01")


@dataclass(slots=True)
class BarSyncStats:
    """单个周期 K 线同步统计。"""

    period: str
    db_path: str
    table_name: str
    target_symbols: int
    rows_written: int
    incremental_symbols: int = 0
    full_symbols: int = 0
    failed_symbols: dict[str, str] = field(default_factory=dict)
    elapsed_seconds: float = 0.0


def _empty_bars_df(
    is_minute: bool, *, include_derivatives: bool = False
) -> pd.DataFrame:
    cols: dict[str, pd.Series] = {
        "symbol": pd.Series(dtype="object"),
        "code": pd.Series(dtype="object"),
        "open": pd.Series(dtype="float64"),
        "high": pd.Series(dtype="float64"),
        "low": pd.Series(dtype="float64"),
        "close": pd.Series(dtype="float64"),
        "vol": pd.Series(dtype="float64"),
        "amount": pd.Series(dtype="float64"),
    }
    if include_derivatives:
        cols["settle"] = pd.Series(dtype="float64")
        cols["position"] = pd.Series(dtype="float64")
    if is_minute:
        cols["datetime"] = pd.Series(dtype="datetime64[ns]")
    cols["trading_date"] = pd.Series(dtype="datetime64[ns]")
    return pd.DataFrame(cols)


def _is_valid_bar(bar: SecurityBar, *, is_minute: bool) -> bool:
    """过滤通达信协议返回的占位/越界日期记录（如 year=0, month=0, day=0）。"""
    if not (1985 <= bar.year <= 2099 and 1 <= bar.month <= 12 and 1 <= bar.day <= 31):
        return False
    if is_minute and not (0 <= bar.hour <= 23 and 0 <= bar.minute <= 59):
        return False
    try:
        date(bar.year, bar.month, bar.day)
    except ValueError:
        return False
    return True


def _bars_to_dataframe(
    rows: list[SecurityBar] | Any,
    *,
    is_minute: bool,
    include_derivatives: bool = False,
    normalize_vol: bool = False,
) -> pd.DataFrame:
    """将 ``get_bars`` 返回转换为匹配 DolphinDB 表结构的 DataFrame。"""
    if include_derivatives:
        target_cols = list(FUT_MIN_BAR_COLUMNS if is_minute else FUT_DAY_BAR_COLUMNS)
    else:
        target_cols = list(MIN_BAR_COLUMNS if is_minute else DAY_BAR_COLUMNS)
    df_existing = to_pandas_frame(rows)

    if df_existing is not None:
        if df_existing.empty:
            return _empty_bars_df(is_minute, include_derivatives=include_derivatives)
        df = df_existing.copy()
        num_cols = ["open", "high", "low", "close", "vol", "amount"]
        if include_derivatives:
            for extra in ("settle", "position"):
                if extra not in df.columns:
                    df[extra] = float("nan")
            num_cols.extend(["settle", "position"])
        for col in num_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        df["symbol"] = df["symbol"].astype(str).str.strip()
        df["code"] = df["code"].astype(str).str.strip()
        if is_minute:
            df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df["trading_date"] = pd.to_datetime(
            df["trading_date"], format="mixed", errors="coerce"
        )
        df = df[target_cols]
    else:
        items = [b for b in (rows or []) if _is_valid_bar(b, is_minute=is_minute)]
        if not items:
            return _empty_bars_df(is_minute, include_derivatives=include_derivatives)
        data: dict[str, Any] = {
            "symbol": [str(b.symbol).strip() for b in items],
            "code": [str(b.code).strip() for b in items],
            "open": [float(b.open) for b in items],
            "high": [float(b.high) for b in items],
            "low": [float(b.low) for b in items],
            "close": [float(b.close) for b in items],
            "vol": [float(b.vol) for b in items],
            "amount": [float(b.amount) for b in items],
        }
        if include_derivatives:
            data["settle"] = [
                float(b.settle) if b.settle is not None else float("nan")
                for b in items
            ]
            data["position"] = [
                float(b.position) if b.position is not None else float("nan")
                for b in items
            ]
        if is_minute:
            data["datetime"] = pd.to_datetime(
                [b.datetime for b in items], errors="coerce"
            )
        data["trading_date"] = pd.to_datetime(
            [b.trading_date for b in items], format="%Y-%m-%d", errors="coerce"
        )
        df = pd.DataFrame(data, columns=target_cols)

    if df.empty:
        return _empty_bars_df(is_minute, include_derivatives=include_derivatives)

    if normalize_vol:
        mults = df["symbol"].map(vol_unit_multiplier)
        df["vol"] = df["vol"] * mults

    time_col = "datetime" if is_minute else "trading_date"
    min_ts = _MIN_MIN_TS if is_minute else _MIN_DAY_TS
    valid = (
        df["symbol"].ne("")
        & df["code"].ne("")
        & df[time_col].notna()
        & (df[time_col] >= min_ts)
    )
    df = df[valid]
    if df.empty:
        return _empty_bars_df(is_minute, include_derivatives=include_derivatives)
    df = df.drop_duplicates(subset=["symbol", time_col], keep="last").reset_index(drop=True)
    return df


def _parse_dt(value: str | date | datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())
    return pd.Timestamp(str(value)).to_pydatetime()


def _parse_periods(
    periods: str | KlinePeriod | int | Sequence[str | KlinePeriod | int],
) -> list[tuple[str, KlinePeriod]]:
    items = [periods] if isinstance(periods, (str, KlinePeriod, int)) else list(periods)
    if not items:
        raise ValueError("periods 不能为空")
    out: list[tuple[str, KlinePeriod]] = []
    seen: set[str] = set()
    for item in items:
        name, kp = parse_period(item)
        if name not in seen:
            seen.add(name)
            out.append((name, kp))
    return out


def _query_last_timestamps(
    conn: Any,
    db_path: str,
    table_name: str,
    *,
    is_minute: bool,
) -> dict[str, pd.Timestamp]:
    """查询 DolphinDB 分区表中各标的的最新时间点。"""
    time_col = "datetime" if is_minute else "trading_date"
    sql = (
        f"select max({time_col}) as last_dt "
        f"from loadTable({_ddb_quote(db_path)}, {_ddb_quote(table_name)}) "
        f"group by symbol"
    )
    df = conn.run(sql)
    if not isinstance(df, pd.DataFrame) or df.empty:
        return {}
    out: dict[str, pd.Timestamp] = {}
    for sym, ts in zip(df["symbol"], df["last_dt"]):
        if pd.notna(ts):
            out[str(sym).strip()] = pd.Timestamp(ts)
    return out


async def _fetch_per_symbol_resilient(
    client: TdxData,
    items: Sequence[tuple[str, datetime | None]],
    period: KlinePeriod,
    *,
    adjust: Adjust,
    count: int,
    end_dt: datetime | None,
    concurrency: int,
    include_derivatives: bool = False,
    normalize_vol: bool = False,
    pbar: ProgressBar | None = None,
) -> tuple[list[pd.DataFrame], dict[str, str]]:
    """逐只并发拉取 K 线（单只失败不连累整批）。"""
    sem = asyncio.Semaphore(max(1, concurrency))
    is_minute = is_minute_period(period)
    frames: list[pd.DataFrame] = []
    failures: dict[str, str] = {}

    async def one(sym: str, s_dt: datetime | None) -> None:
        async with sem:
            try:
                if s_dt is not None or end_dt is not None:
                    raw = await client.get_bars(
                        sym,
                        period,
                        adjust=adjust,
                        start_date=s_dt,
                        end_date=end_dt,
                    )
                else:
                    raw = await client.get_bars(
                        sym,
                        period,
                        count=count,
                        adjust=adjust,
                        pipeline=1,
                    )
                df = _bars_to_dataframe(
                    raw,
                    is_minute=is_minute,
                    include_derivatives=include_derivatives,
                    normalize_vol=normalize_vol,
                )
                if not df.empty:
                    frames.append(df)
                if pbar is not None:
                    pbar.advance(1)
            except Exception as exc:  # noqa: BLE001 - 单只标的失败不中断其余标的落盘
                failures[sym] = str(exc)
                if pbar is not None:
                    pbar.advance(1, failed=1)
                log.warning("[%s] 获取 %s 失败: %s", period.name.lower(), sym, exc)

    await asyncio.gather(*(one(sym, s_dt) for sym, s_dt in items))
    return frames, failures


def _filter_by_last_ts(
    df: pd.DataFrame,
    last_dt_map: dict[str, pd.Timestamp],
    *,
    is_minute: bool,
) -> pd.DataFrame:
    if df.empty or not last_dt_map:
        return df
    time_col = "datetime" if is_minute else "trading_date"
    cutoff = df["symbol"].map(last_dt_map)
    keep = cutoff.isna() | (df[time_col] >= cutoff)
    return df[keep].reset_index(drop=True)


async def _sync_one_period(
    client: TdxData,
    conn: Any,
    cfg: DdbConfig,
    symbols: list[str],
    period_name: str,
    period: KlinePeriod,
    *,
    mode: Literal["incremental", "all"],
    start_dt: datetime | None,
    end_dt: datetime | None,
    adjust: Adjust,
    batch_size: int,
    concurrency: int,
    max_bars: int | None,
    ensure_tables: bool,
    show_progress: bool,
    progress_callback: Callable[[str, int, int, int], None] | None,
    include_derivatives: bool = False,
    normalize_vol: bool = False,
) -> BarSyncStats:
    is_minute = is_minute_period(period_name)
    target_table = futures_table_name(period_name) if include_derivatives else period_name
    if ensure_tables:
        if include_derivatives:
            db_path, table_name, _ = ensure_futures_period_table(conn, period_name, cfg)
        else:
            db_path, table_name, _ = ensure_period_table(conn, period_name, cfg)
    else:
        db_path = cfg.db_for_period(period_name)
        table_name = target_table

    stats = BarSyncStats(
        period=table_name,
        db_path=db_path,
        table_name=table_name,
        target_symbols=len(symbols),
        rows_written=0,
    )
    if not symbols:
        return stats

    pbar = ProgressBar(table_name, len(symbols), enabled=show_progress, unit="行")
    cap = int(max_bars) if max_bars is not None else FULL_MAX_BARS[period]
    chunk_n = max(1, int(batch_size))

    # 显式传了 start_dt：无论 mode，按指定区间分批下载并 upsert
    if start_dt is not None:
        stats.incremental_symbols = len(symbols)
        for pos in range(0, len(symbols), chunk_n):
            chunk = symbols[pos : pos + chunk_n]
            frames, failures = await _fetch_chunk_date_range(
                client,
                chunk,
                period,
                adjust=adjust,
                start_dt=start_dt,
                end_dt=end_dt,
                concurrency=concurrency,
                is_minute=is_minute,
                include_derivatives=include_derivatives,
                normalize_vol=normalize_vol,
            )
            stats.failed_symbols.update(failures)
            written = _flush_frames(conn, db_path, table_name, frames)
            stats.rows_written += written
            pbar.advance(len(chunk), rows=written, failed=len(failures))
            if progress_callback:
                progress_callback(table_name, min(pos + len(chunk), len(symbols)), len(symbols), written)
        stats.elapsed_seconds = pbar.finish()
        return stats

    last_dt_map: dict[str, pd.Timestamp] = {}
    if mode == "incremental":
        all_last = _query_last_timestamps(conn, db_path, table_name, is_minute=is_minute)
        last_dt_map = {s: all_last[s] for s in symbols if s in all_last}

    inc_syms = [s for s in symbols if s in last_dt_map]
    full_syms = [s for s in symbols if s not in last_dt_map]
    stats.incremental_symbols = len(inc_syms)
    stats.full_symbols = len(full_syms)

    done_count = 0

    # 1) 增量标的路径：按相同起始日期分桶，满 16 只走高速批量流水线
    if inc_syms:
        buckets: dict[pd.Timestamp, list[str]] = defaultdict(list)
        for sym in inc_syms:
            ts = last_dt_map[sym]
            bucket_ts = ts.normalize()
            buckets[bucket_ts].append(sym)

        small_items: list[tuple[str, datetime | None]] = []
        for bucket_ts, bucket_syms in sorted(buckets.items()):
            if len(bucket_syms) < _BULK_THRESHOLD:
                for sym in bucket_syms:
                    small_items.append((sym, last_dt_map[sym].to_pydatetime()))
                continue

            b_start_dt = bucket_ts.to_pydatetime()
            for pos in range(0, len(bucket_syms), chunk_n):
                chunk = bucket_syms[pos : pos + chunk_n]
                frames, failures = await _fetch_chunk_date_range(
                    client,
                    chunk,
                    period,
                    adjust=adjust,
                    start_dt=b_start_dt,
                    end_dt=end_dt,
                    concurrency=concurrency,
                    is_minute=is_minute,
                    include_derivatives=include_derivatives,
                    normalize_vol=normalize_vol,
                )
                stats.failed_symbols.update(failures)
                filtered = [
                    _filter_by_last_ts(f, last_dt_map, is_minute=is_minute)
                    for f in frames
                ]
                written = _flush_frames(conn, db_path, table_name, filtered)
                stats.rows_written += written
                done_count += len(chunk)
                pbar.advance(len(chunk), rows=written, failed=len(failures))
                if progress_callback:
                    progress_callback(table_name, done_count, len(symbols), written)

        for pos in range(0, len(small_items), chunk_n):
            chunk_items = small_items[pos : pos + chunk_n]
            frames, failures = await _fetch_per_symbol_resilient(
                client,
                chunk_items,
                period,
                adjust=adjust,
                count=cap,
                end_dt=end_dt,
                concurrency=concurrency,
                include_derivatives=include_derivatives,
                normalize_vol=normalize_vol,
                pbar=pbar,
            )
            stats.failed_symbols.update(failures)
            filtered = [
                _filter_by_last_ts(f, last_dt_map, is_minute=is_minute)
                for f in frames
            ]
            written = _flush_frames(conn, db_path, table_name, filtered)
            stats.rows_written += written
            pbar.add_rows(written)
            done_count += len(chunk_items)
            if progress_callback:
                progress_callback(table_name, done_count, len(symbols), written)

    # 2) 全量/新标的路径：逐只并发并在短页自动停止，按批写库
    for pos in range(0, len(full_syms), chunk_n):
        chunk = full_syms[pos : pos + chunk_n]
        chunk_items = [(sym, None) for sym in chunk]
        frames, failures = await _fetch_per_symbol_resilient(
            client,
            chunk_items,
            period,
            adjust=adjust,
            count=cap,
            end_dt=end_dt,
            concurrency=concurrency,
            include_derivatives=include_derivatives,
            normalize_vol=normalize_vol,
            pbar=pbar,
        )
        stats.failed_symbols.update(failures)
        written = _flush_frames(conn, db_path, table_name, frames)
        stats.rows_written += written
        pbar.add_rows(written)
        done_count += len(chunk)
        if progress_callback:
            progress_callback(table_name, done_count, len(symbols), written)

    stats.elapsed_seconds = pbar.finish()
    log.info(
        "save_history_bar[%s] 完成: targets=%d (inc=%d, full=%d), rows=%d, failed=%d, elapsed=%s",
        table_name,
        stats.target_symbols,
        stats.incremental_symbols,
        stats.full_symbols,
        stats.rows_written,
        len(stats.failed_symbols),
        format_duration(stats.elapsed_seconds),
    )
    return stats


async def _fetch_chunk_date_range(
    client: TdxData,
    chunk: Sequence[str],
    period: KlinePeriod,
    *,
    adjust: Adjust,
    start_dt: datetime,
    end_dt: datetime | None,
    concurrency: int,
    is_minute: bool,
    include_derivatives: bool = False,
    normalize_vol: bool = False,
) -> tuple[list[pd.DataFrame], dict[str, str]]:
    """按日期区间拉取一批标的；批量失败时自动降级为逐只容错重试。"""
    try:
        raw = await client.get_bars(
            list(chunk),
            period,
            adjust=adjust,
            start_date=start_dt,
            end_date=end_dt,
            concurrency=concurrency,
        )
        df = _bars_to_dataframe(
            raw,
            is_minute=is_minute,
            include_derivatives=include_derivatives,
            normalize_vol=normalize_vol,
        )
        return ([df] if not df.empty else []), {}
    except Exception as exc:  # noqa: BLE001 - 批量拉取异常时降级为逐只重试
        log.warning(
            "[%s] 批量拉取 %d 只标的失败 (%s)，降级为逐只重试",
            period.name.lower(),
            len(chunk),
            exc,
        )
        return await _fetch_per_symbol_resilient(
            client,
            [(s, start_dt) for s in chunk],
            period,
            adjust=adjust,
            count=FULL_MAX_BARS[period],
            end_dt=end_dt,
            concurrency=concurrency,
            include_derivatives=include_derivatives,
            normalize_vol=normalize_vol,
        )


def _flush_frames(
    conn: Any,
    db_path: str,
    table_name: str,
    frames: list[pd.DataFrame],
) -> int:
    non_empty = [f for f in frames if not f.empty]
    if not non_empty:
        return 0
    df = non_empty[0] if len(non_empty) == 1 else pd.concat(non_empty, ignore_index=True)
    return append_dataframe(conn, db_path, table_name, df)


async def async_save_history_bar(
    data_types: str | Sequence[str] = ("stock",),
    periods: str | KlinePeriod | int | Sequence[str | KlinePeriod | int] = ("day",),
    *,
    symbols: str | Sequence[str] | None = None,
    markets: str | Sequence[str] | None = None,
    mode: Literal["incremental", "all"] = "incremental",
    start_date: str | date | datetime | None = None,
    end_date: str | date | datetime | None = None,
    other_codes: Sequence[str] | None = None,
    adjust: Adjust | str | int = Adjust.NONE,
    normalize_vol: bool = False,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    batch_size: int = 200,
    concurrency: int = 8,
    max_bars: int | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
    progress_callback: Callable[[str, int, int, int], None] | None = None,
) -> dict[str, BarSyncStats]:
    """异步下载并保存指定标的类型/市场/代码与周期的 K 线至 DolphinDB（含港美股及期货 settle/position）。"""
    mode_norm = str(mode).strip().lower()
    if mode_norm not in ("incremental", "all"):
        raise ValueError(f"mode 必须为 'incremental' 或 'all'，收到: {mode!r}")

    cfg = config or DdbConfig()
    parsed_periods = _parse_periods(periods)
    adj = parse_adjust(adjust)
    start_dt = _parse_dt(start_date)
    end_dt = _parse_dt(end_date)

    t_total = time.perf_counter()
    results: dict[str, BarSyncStats] = {}
    with ddb_session(cfg, session) as conn:
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            target_symbols = await resolve_target_symbols(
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
            equity_syms = [s for s in target_symbols if not is_derivative_symbol(s)]
            fut_syms = [s for s in target_symbols if is_derivative_symbol(s)]

            for period_name, kp in parsed_periods:
                if equity_syms or not fut_syms:
                    results[period_name] = await _sync_one_period(
                        client,
                        conn,
                        cfg,
                        equity_syms,
                        period_name,
                        kp,
                        mode=mode_norm,  # type: ignore[arg-type]
                        start_dt=start_dt,
                        end_dt=end_dt,
                        adjust=adj,
                        batch_size=batch_size,
                        concurrency=concurrency,
                        max_bars=max_bars,
                        ensure_tables=ensure_tables,
                        show_progress=show_progress,
                        progress_callback=progress_callback,
                        include_derivatives=False,
                        normalize_vol=normalize_vol,
                    )
                if fut_syms:
                    fut_key = futures_table_name(period_name) if equity_syms else period_name
                    results[fut_key] = await _sync_one_period(
                        client,
                        conn,
                        cfg,
                        fut_syms,
                        period_name,
                        kp,
                        mode=mode_norm,  # type: ignore[arg-type]
                        start_dt=start_dt,
                        end_dt=end_dt,
                        adjust=adj,
                        batch_size=batch_size,
                        concurrency=concurrency,
                        max_bars=max_bars,
                        ensure_tables=ensure_tables,
                        show_progress=show_progress,
                        progress_callback=progress_callback,
                        include_derivatives=True,
                        normalize_vol=normalize_vol,
                    )
    if show_progress:
        total_rows = sum(st.rows_written for st in results.values())
        total_elapsed = time.perf_counter() - t_total
        sys.stderr.write(
            f"下载保存完成（{len(results)} 个周期，共写入 {total_rows:,} 行，"
            f"总下载时长: {format_duration(total_elapsed)}）\n"
        )
        sys.stderr.flush()
    return results


def save_history_bar(
    data_types: str | Sequence[str] = ("stock",),
    periods: str | KlinePeriod | int | Sequence[str | KlinePeriod | int] = ("day",),
    *,
    symbols: str | Sequence[str] | None = None,
    markets: str | Sequence[str] | None = None,
    mode: Literal["incremental", "all"] = "incremental",
    start_date: str | date | datetime | None = None,
    end_date: str | date | datetime | None = None,
    other_codes: Sequence[str] | None = None,
    adjust: Adjust | str | int = Adjust.NONE,
    normalize_vol: bool = False,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    batch_size: int = 200,
    concurrency: int = 8,
    max_bars: int | None = None,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
    progress_callback: Callable[[str, int, int, int], None] | None = None,
) -> dict[str, BarSyncStats]:
    """同步版 ``async_save_history_bar``，支持全量与增量下载并写入 DolphinDB。"""
    return run_async(
        lambda: async_save_history_bar(
            data_types=data_types,
            periods=periods,
            symbols=symbols,
            markets=markets,
            mode=mode,
            start_date=start_date,
            end_date=end_date,
            other_codes=other_codes,
            adjust=adjust,
            normalize_vol=normalize_vol,
            config=config,
            td=td,
            session=session,
            batch_size=batch_size,
            concurrency=concurrency,
            max_bars=max_bars,
            ensure_tables=ensure_tables,
            from_ddb_universe=from_ddb_universe,
            use_cache=use_cache,
            show_progress=show_progress,
            progress_callback=progress_callback,
        ),
        has_external_td=td is not None,
    )
