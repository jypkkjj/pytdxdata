"""get_xdxr 除权除息下载、结构对齐与 DolphinDB 持久化。"""
from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

import pandas as pd

from pytdxdata import TdxData
from pytdxdata.models import XdxrRecord
from pytdxdata.symbols import parse_symbol, parse_symbols

from ._helpers import (
    append_dataframe,
    run_async,
    sql_string_list,
    sql_string_literal,
    tdx_client,
    to_pandas_frame,
)
from ._progress import ProgressBar, format_duration
from .config import XDXR_COLUMNS, DdbConfig
from .schema import _ddb_quote, ddb_session, ensure_xdxr_table
from .universe import resolve_target_symbols

log = logging.getLogger(__name__)

_MIN_XDXR_DATE = pd.Timestamp("1985-01-01")

_XDXR_FLOAT_COLS: tuple[str, ...] = (
    "fenhong",
    "peigujia",
    "songzhuangu",
    "peigu",
    "suogu",
    "xingquanjia",
    "fenshu",
    "panqian_liutong",
    "qian_zongguben",
    "panhou_liutong",
    "hou_zongguben",
)


@dataclass(slots=True)
class XdxrSyncStats:
    """``save_xdxr`` 执行结果摘要。"""

    db_path: str
    table_name: str
    target_symbols: int
    succeeded_symbols: int
    rows_written: int
    created_table: bool = False
    failed_symbols: dict[str, str] = field(default_factory=dict)
    elapsed_seconds: float = 0.0


def _empty_xdxr_df() -> pd.DataFrame:
    cols: dict[str, pd.Series] = {
        "symbol": pd.Series(dtype="object"),
        "code": pd.Series(dtype="object"),
        "date": pd.Series(dtype="datetime64[ns]"),
        "category": pd.Series(dtype="int32"),
        "name": pd.Series(dtype="object"),
    }
    for col in _XDXR_FLOAT_COLS:
        cols[col] = pd.Series(dtype="float64")
    return pd.DataFrame(cols)


def _is_valid_xdxr(rec: XdxrRecord) -> bool:
    if not (1985 <= rec.year <= 2099 and 1 <= rec.month <= 12 and 1 <= rec.day <= 31):
        return False
    try:
        date(rec.year, rec.month, rec.day)
    except ValueError:
        return False
    return True


def _xdxr_to_dataframe(rows: list[XdxrRecord] | Any) -> pd.DataFrame:
    """将 ``get_xdxr`` 返回（dataclass 列表或 DataFrame）转换为统一宽表。"""
    target_cols = list(XDXR_COLUMNS)
    df_existing = to_pandas_frame(rows)

    if df_existing is not None:
        if df_existing.empty:
            return _empty_xdxr_df()
        df = df_existing.copy()
        if "date" not in df.columns and {"year", "month", "day"}.issubset(df.columns):
            df["date"] = pd.to_datetime(df[["year", "month", "day"]], errors="coerce")
        else:
            df["date"] = pd.to_datetime(df["date"], format="mixed", errors="coerce")
        df["symbol"] = df["symbol"].astype(str).str.strip()
        df["code"] = df["code"].astype(str).str.strip()
        df["category"] = (
            pd.to_numeric(df["category"], errors="coerce").fillna(0).astype("int32")
        )
        df["name"] = df["name"].fillna("").astype(str).str.strip()
        for col in _XDXR_FLOAT_COLS:
            if col not in df.columns:
                df[col] = 0.0
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0).astype("float64")
        df = df[target_cols]
    else:
        items = [r for r in (rows or []) if _is_valid_xdxr(r)]
        if not items:
            return _empty_xdxr_df()
        data: dict[str, Any] = {
            "symbol": [str(r.symbol).strip() for r in items],
            "code": [str(r.code).strip() for r in items],
            "date": pd.to_datetime(
                [r.date for r in items], format="%Y-%m-%d", errors="coerce"
            ),
            "category": pd.Series([int(r.category) for r in items], dtype="int32"),
            "name": [str(r.name or "").strip() for r in items],
        }
        for col in _XDXR_FLOAT_COLS:
            data[col] = [float(getattr(r, col, 0.0) or 0.0) for r in items]
        df = pd.DataFrame(data, columns=target_cols)

    if df.empty:
        return _empty_xdxr_df()
    valid = (
        df["symbol"].ne("")
        & df["code"].ne("")
        & df["date"].notna()
        & (df["date"] >= _MIN_XDXR_DATE)
    )
    df = df[valid].reset_index(drop=True)
    return df if not df.empty else _empty_xdxr_df()


def _validate_a_share_symbols(symbols: Sequence[str]) -> list[str]:
    parsed = parse_symbols(list(symbols))
    ex_syms = [s.text for s in parsed if s.is_ex]
    if ex_syms:
        preview = ", ".join(ex_syms[:5])
        raise ValueError(f"get_xdxr 仅支持 A 股标的，不支持扩展市场: {preview}")
    return [s.text for s in parsed]


async def _fetch_xdxr_batch(
    client: TdxData,
    batch: Sequence[str],
    *,
    concurrency: int,
    pbar: ProgressBar,
) -> tuple[list[str], pd.DataFrame, dict[str, str]]:
    sem = asyncio.Semaphore(max(1, concurrency))
    frames: list[pd.DataFrame] = []
    succeeded: list[str] = []
    failures: dict[str, str] = {}

    async def one(sym: str) -> None:
        async with sem:
            try:
                raw = await client.get_xdxr(sym)
                df = _xdxr_to_dataframe(raw)
                succeeded.append(sym)
                if not df.empty:
                    frames.append(df)
                pbar.advance(1)
            except Exception as exc:  # noqa: BLE001 - 单只失败不连累整批
                failures[sym] = str(exc)
                pbar.advance(1, failed=1)
                log.warning("[xdxr] 获取 %s 失败: %s", sym, exc)

    await asyncio.gather(*(one(sym) for sym in batch))
    merged = pd.concat(frames, ignore_index=True) if frames else _empty_xdxr_df()
    return succeeded, merged, failures


async def async_save_xdxr(
    data_types: str | Sequence[str] = ("stock", "etf"),
    *,
    symbols: str | Sequence[str] | None = None,
    other_codes: Sequence[str] | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    batch_size: int = 200,
    concurrency: int = 12,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> XdxrSyncStats:
    """异步下载 A 股 ``get_xdxr`` 除权除息历史并写入 DolphinDB ``xdxr`` 表。

    参数:
        data_types: 未显式传 ``symbols`` 时按类型筛选标的，支持 ``stock/etf/index/other/all``，
            默认 ``('stock', 'etf')``。
        symbols: 可选显式标的列表（如 ``['sz000001', 'sh600000']``）；传入后忽略 ``data_types``。
        other_codes: ``data_types`` 含 ``'other'`` 或 ``'all'`` 时的自定义代码列表。
        config: DolphinDB 与缓存配置。
        td: 可选外部已启动的 ``TdxData`` 实例。
        session: 可选外部已连接的 ``dolphindb.session``。
        batch_size: 每批删除旧数据并写入 DolphinDB 的标的数量（默认 200）。
        concurrency: 并发拉取协程数（默认 12）。
        ensure_tables: 写入前是否自动确保 ``xdxr`` 表存在（默认 ``True``）。
        from_ddb_universe: 是否优先从 DolphinDB ``universe`` 表读取沪深清单。
        use_cache: 是否启用 pytdxdata 本地磁盘缓存（默认 ``False``）。
        show_progress: 是否显示进度条并在结束时打印总耗时（默认 ``True``）。
    """
    cfg = config or DdbConfig()

    with ddb_session(cfg, session) as conn:
        created = False
        if ensure_tables:
            db_path, tbl_name, created = ensure_xdxr_table(conn, cfg)
        else:
            db_path, tbl_name = cfg.meta_db, cfg.xdxr_table

        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            if symbols is not None:
                target_syms = _validate_a_share_symbols(
                    [symbols] if isinstance(symbols, str) else list(symbols)
                )
            else:
                resolved = await resolve_target_symbols(
                    data_types,
                    other_codes=other_codes,
                    cfg=cfg,
                    client=client,
                    conn=conn,
                    from_ddb_universe=from_ddb_universe,
                    show_progress=show_progress,
                )
                target_syms = _validate_a_share_symbols(resolved) if resolved else []

            stats = XdxrSyncStats(
                db_path=db_path,
                table_name=tbl_name,
                target_symbols=len(target_syms),
                succeeded_symbols=0,
                rows_written=0,
                created_table=created,
            )
            if not target_syms:
                return stats

            pbar = ProgressBar("xdxr", len(target_syms), enabled=show_progress, unit="行")
            chunk_n = max(1, int(batch_size))
            db_q = sql_string_literal(db_path)
            tbl_q = sql_string_literal(tbl_name)

            for pos in range(0, len(target_syms), chunk_n):
                chunk = target_syms[pos : pos + chunk_n]
                succeeded, df_batch, failures = await _fetch_xdxr_batch(
                    client,
                    chunk,
                    concurrency=concurrency,
                    pbar=pbar,
                )
                stats.failed_symbols.update(failures)
                stats.succeeded_symbols += len(succeeded)

                # 仅清理本批成功拉取标的的旧记录，避免失败标的被误删
                if succeeded:
                    vec = sql_string_list(succeeded)
                    conn.run(
                        f"pt = loadTable({db_q}, {tbl_q}); delete from pt where symbol in {vec}"
                    )
                    written = append_dataframe(conn, db_path, tbl_name, df_batch)
                    stats.rows_written += written
                    pbar.add_rows(written)

            stats.elapsed_seconds = pbar.finish()

    if show_progress:
        sys.stderr.write(
            f"除权除息下载完成（标的 {stats.succeeded_symbols}/{stats.target_symbols}，"
            f"写入 {stats.rows_written:,} 行，总下载时长: {format_duration(stats.elapsed_seconds)}）\n"
        )
        sys.stderr.flush()

    log.info(
        "save_xdxr 完成: targets=%d, ok=%d, rows=%d, failed=%d, elapsed=%s",
        stats.target_symbols,
        stats.succeeded_symbols,
        stats.rows_written,
        len(stats.failed_symbols),
        format_duration(stats.elapsed_seconds),
    )
    return stats


def save_xdxr(
    data_types: str | Sequence[str] = ("stock", "etf"),
    *,
    symbols: str | Sequence[str] | None = None,
    other_codes: Sequence[str] | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    batch_size: int = 200,
    concurrency: int = 12,
    ensure_tables: bool = True,
    from_ddb_universe: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> XdxrSyncStats:
    """同步版 ``async_save_xdxr``，下载 A 股除权除息/股本变动历史并写入 DolphinDB。"""
    return run_async(
        lambda: async_save_xdxr(
            data_types=data_types,
            symbols=symbols,
            other_codes=other_codes,
            config=config,
            td=td,
            session=session,
            batch_size=batch_size,
            concurrency=concurrency,
            ensure_tables=ensure_tables,
            from_ddb_universe=from_ddb_universe,
            use_cache=use_cache,
            show_progress=show_progress,
        ),
        has_external_td=td is not None,
    )


def _format_ddb_date(val: str | date | datetime) -> str:
    return pd.Timestamp(val).strftime("%Y.%m.%d")


def load_xdxr(
    symbols: str | Sequence[str] | None = None,
    *,
    category: int | Sequence[int] | None = None,
    start_date: str | date | datetime | None = None,
    end_date: str | date | datetime | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB 读取 ``xdxr`` 除权除息记录，支持按标的、类别与日期过滤。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        if not conn.existsTable(cfg.meta_db, cfg.xdxr_table):
            return _empty_xdxr_df()

        conds: list[str] = []
        if symbols is not None:
            raw_syms = [symbols] if isinstance(symbols, str) else list(symbols)
            norm_syms = [parse_symbol(s).text for s in raw_syms]
            if not norm_syms:
                return _empty_xdxr_df()
            conds.append(f"symbol in {sql_string_list(norm_syms)}")
        if category is not None:
            cats = [category] if isinstance(category, int) else [int(c) for c in category]
            if not cats:
                return _empty_xdxr_df()
            conds.append(f"category in [{','.join(str(c) for c in cats)}]")
        if start_date is not None:
            conds.append(f"date >= {_format_ddb_date(start_date)}")
        if end_date is not None:
            conds.append(f"date <= {_format_ddb_date(end_date)}")

        db_q = _ddb_quote(cfg.meta_db)
        tbl_q = _ddb_quote(cfg.xdxr_table)
        where_clause = f" where {' and '.join(conds)}" if conds else ""
        sql = f"select * from loadTable({db_q}, {tbl_q}){where_clause} order by symbol, date, category"
        df = conn.run(sql)
        return df if isinstance(df, pd.DataFrame) else _empty_xdxr_df()
