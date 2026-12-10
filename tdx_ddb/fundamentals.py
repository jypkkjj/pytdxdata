"""财务快照、专业历史财报、行业/板块与指数成分维表 DolphinDB 存盘与读取。"""
from __future__ import annotations

import json
import math
import time
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

import pandas as pd

from pytdxdata import TdxData
from pytdxdata.models import FinanceRecord, FinancialRecord
from pytdxdata.symbols import format_symbol, parse_symbol

from ._helpers import (
    ExtraSyncStats,
    append_dataframe,
    ddb_date_literal,
    delete_by_where,
    infer_cn_symbol,
    load_code_to_symbol_map,
    parse_trade_date,
    query_extra_table,
    resolve_trade_date,
    run_async,
    sql_string_list,
    sql_string_literal,
    tdx_client,
)
from ._progress import ProgressBar
from .config import (
    BLOCK_MEMBER_COLUMNS,
    BOARD_COLUMNS,
    FINANCE_SNAPSHOT_COLUMNS,
    FINANCIAL_FILE_COLUMNS,
    FINANCIAL_REPORT_COLUMNS,
    INDEX_MEMBER_COLUMNS,
    INDUSTRY_COLUMNS,
    DdbConfig,
)
from .market_data import _empty_df_with_cols, _sync_cn_daily_dataset
from .schema import ddb_session, ensure_extra_table

_FINANCE_FLOAT_FIELDS: tuple[str, ...] = (
    "liutong_guben",
    "zong_guben",
    "guojia_gu",
    "faqiren_faren_gu",
    "faren_gu",
    "b_gu",
    "h_gu",
    "zhigong_gu",
    "gudong_renshu",
    "zong_zichan",
    "liudong_zichan",
    "guding_zichan",
    "wuxing_zichan",
    "liudong_fuzhai",
    "changqi_fuzhai",
    "ziben_gongjijin",
    "jing_zichan",
    "zhuying_shouru",
    "zhuying_lirun",
    "yingshou_zhangkuan",
    "yingye_lirun",
    "touzi_shouyu",
    "jingying_xianjinliu",
    "zong_xianjinliu",
    "cunhuo",
    "lirun_zonghe",
    "shuihou_lirun",
    "jing_lirun",
    "weifen_lirun",
    "meigujing_zichan",
    "reserve2",
)


# --------------------------------------------------------------------------- #
# 1. 财务与股本快照 (get_finance -> dfs://tdx_meta.finance_snapshot)
# --------------------------------------------------------------------------- #


def _empty_finance_snapshot_df() -> pd.DataFrame:
    dtypes = {
        "trading_date": "datetime64[ns]",
        "updated_date": "int32",
        "ipo_date": "int32",
        "province": "int32",
        "industry": "int32",
        **{c: "float64" for c in _FINANCE_FLOAT_FIELDS},
    }
    return _empty_df_with_cols(FINANCE_SNAPSHOT_COLUMNS, dtypes)


def _finance_to_df(rows: Sequence[FinanceRecord] | Any, trade_day: date) -> pd.DataFrame:
    items: list[FinanceRecord] = list(rows or [])
    if not items:
        return _empty_finance_snapshot_df()
    td_ts = pd.Timestamp(trade_day)
    data: dict[str, Any] = {
        "symbol": [str(it.symbol or format_symbol(it.market, it.code)).strip() for it in items],
        "code": [str(it.code).strip() for it in items],
        "trading_date": td_ts,
        "updated_date": [int(it.updated_date) for it in items],
        "ipo_date": [int(it.ipo_date) for it in items],
        "province": [int(it.province) for it in items],
        "industry": [int(it.industry) for it in items],
    }
    for fname in _FINANCE_FLOAT_FIELDS:
        data[fname] = [float(getattr(it, fname, 0.0) or 0.0) for it in items]
    df = pd.DataFrame(data, columns=list(FINANCE_SNAPSHOT_COLUMNS))
    return df[df["symbol"].ne("")].drop_duplicates(subset=["symbol", "trading_date"], keep="last").reset_index(drop=True)


async def _fetch_finance_df(client: TdxData, chunk: list[str], td_day: date) -> pd.DataFrame:
    return _finance_to_df(await client.get_finance(chunk), td_day)


async def async_save_finance_snapshot(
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
    """拉取最新财务与股本快照 ``get_finance`` 并按交易日归档到 ``dfs://tdx_meta.finance_snapshot``。"""
    return await _sync_cn_daily_dataset(
        dataset="finance_snapshot",
        table_key="finance_snapshot",
        empty_factory=_empty_finance_snapshot_df,
        fetch_fn=_fetch_finance_df,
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


def save_finance_snapshot(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_finance_snapshot`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_finance_snapshot(**kwargs), has_external_td=has_td)


def get_finance_snapshot(
    symbols: str | Sequence[str] | None = None,
    *,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``finance_snapshot`` 表读取历史财务快照。"""
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.meta_db,
            cfg.finance_snapshot_table,
            _empty_finance_snapshot_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            order_cols=("symbol", "trading_date"),
            limit=limit,
        )


# --------------------------------------------------------------------------- #
# 2. 专业历史财报 gpcw (get_financial_records_parsed -> dfs://tdx_meta.financial_reports)
# --------------------------------------------------------------------------- #


def _empty_financial_reports_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        FINANCIAL_REPORT_COLUMNS,
        {
            "market": "int32",
            "report_date": "datetime64[ns]",
            "field_count": "int32",
        },
    )


def _encode_fields_json(values: Sequence[float]) -> str:
    cleaned = [round(float(x), 6) if math.isfinite(float(x)) else None for x in values]
    return json.dumps(cleaned, separators=(",", ":"))


def _financial_records_to_df(rows: Sequence[FinancialRecord]) -> pd.DataFrame:
    items = [r for r in (rows or []) if 19900101 <= int(r.report_date) <= 20991231]
    if not items:
        return _empty_financial_reports_df()
    df = pd.DataFrame(
        {
            "symbol": [format_symbol(int(r.market), str(r.code).strip()) for r in items],
            "market": [int(r.market) for r in items],
            "code": [str(r.code).strip() for r in items],
            "report_date": pd.to_datetime([f"{int(r.report_date):08d}" for r in items], format="%Y%m%d"),
            "field_count": [len(r.fields) for r in items],
            "fields_json": [_encode_fields_json(r.fields) for r in items],
        },
        columns=list(FINANCIAL_REPORT_COLUMNS),
    )
    return df[df["symbol"].ne("")].drop_duplicates(subset=["symbol", "report_date"], keep="last").reset_index(drop=True)


def _load_synced_file_hashes(conn: Any, cfg: DdbConfig) -> dict[str, str]:
    if not conn.existsTable(cfg.meta_db, cfg.financial_files_table):
        return {}
    df = conn.run(
        f"select filename, hash from loadTable({sql_string_literal(cfg.meta_db)}, "
        f"{sql_string_literal(cfg.financial_files_table)})"
    )
    if not isinstance(df, pd.DataFrame) or df.empty:
        return {}
    return {
        str(fn).strip(): str(h).strip()
        for fn, h in zip(df["filename"], df["hash"])
        if str(fn).strip()
    }


async def async_save_financial_reports(
    *,
    filenames: Sequence[str] | None = None,
    limit_files: int | None = None,
    force: bool = False,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
    show_progress: bool = True,
) -> ExtraSyncStats:
    """增量同步 ``gpcw*.zip/.dat`` 专业历史财报到 ``dfs://tdx_meta.financial_reports``（按 MD5 跳过未变文件）。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    rows_written = 0
    failures: dict[str, str] = {}

    with ddb_session(cfg, session) as conn:
        if ensure_tables:
            db_path, tbl, _ = ensure_extra_table(conn, "financial_reports", cfg)
            _, files_tbl, _ = ensure_extra_table(conn, "financial_files", cfg)
        else:
            db_path, tbl = cfg.meta_db, cfg.financial_reports_table
            files_tbl = cfg.financial_files_table

        synced_hashes = {} if force else _load_synced_file_hashes(conn, cfg)
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            infos = await client.get_financial_file_infos()
            if filenames is not None:
                wanted = {str(f).strip() for f in filenames}
                infos = [inf for inf in infos if inf.filename in wanted]
            else:
                # 过滤未公布财报的空占位文件（如年末 164B 仅含空 zip 头的壳文件）
                infos = [inf for inf in infos if int(inf.filesize) >= 512]
                if limit_files is not None and limit_files > 0:
                    infos = sorted(infos, key=lambda x: x.filename, reverse=True)[: int(limit_files)]

            pending = [
                inf for inf in infos
                if force or synced_hashes.get(inf.filename) != inf.hash
            ]
            pbar = ProgressBar("financial_reports", len(pending), enabled=show_progress, unit="行")
            for inf in pending:
                try:
                    recs = await client.get_financial_records_parsed(inf.filename)
                    df = _financial_records_to_df(recs)
                    written = 0
                    if not df.empty:
                        rep_dates = sorted({pd.Timestamp(d).date() for d in df["report_date"].unique()})
                        for rd in rep_dates:
                            delete_by_where(
                                conn, db_path, tbl, f"report_date = {ddb_date_literal(rd)}"
                            )
                        written = append_dataframe(conn, db_path, tbl, df)
                        rows_written += written
                        rep_ts = pd.Timestamp(rep_dates[0])
                        delete_by_where(
                            conn,
                            db_path,
                            files_tbl,
                            f"filename = {sql_string_literal(inf.filename)}",
                        )
                        meta_df = pd.DataFrame(
                            [
                                {
                                    "filename": inf.filename,
                                    "hash": inf.hash,
                                    "filesize": int(inf.filesize),
                                    "report_date": rep_ts,
                                    "row_count": int(written),
                                    "synced_at": pd.Timestamp.now(),
                                }
                            ],
                            columns=list(FINANCIAL_FILE_COLUMNS),
                        )
                        append_dataframe(conn, db_path, files_tbl, meta_df)
                        pbar.advance(1, rows=written)
                    else:
                        failures[inf.filename] = "解析结果为 0 条记录（上游返回空数据或无效财报）"
                        pbar.advance(1, failed=1)
                except Exception as exc:  # noqa: BLE001
                    failures[inf.filename] = str(exc)
                    pbar.advance(1, failed=1)
            pbar.finish()

    return ExtraSyncStats(
        dataset="financial_reports",
        db_path=db_path,
        table_name=tbl,
        target_count=len(pending),
        rows_written=rows_written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_financial_reports(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_financial_reports`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_financial_reports(**kwargs), has_external_td=has_td)


def get_financial_reports(
    symbols: str | Sequence[str] | None = None,
    *,
    report_date: str | date | datetime | int | None = None,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    parse_fields: bool = True,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``financial_reports`` 表读取专业历史财报。"""
    cfg = config or DdbConfig()
    extra_conds: list[str] = []
    if report_date is not None:
        extra_conds.append(f"report_date = {ddb_date_literal(parse_trade_date(report_date))}")
    with ddb_session(cfg, session) as conn:
        df = query_extra_table(
            conn,
            cfg.meta_db,
            cfg.financial_reports_table,
            _empty_financial_reports_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            date_col="report_date",
            extra_conds=extra_conds,
            order_cols=("symbol", "report_date"),
            limit=limit,
        )
    if parse_fields and not df.empty and "fields_json" in df.columns:
        df = df.copy()
        df["fields"] = [json.loads(s) if isinstance(s, str) and s else [] for s in df["fields_json"]]
        df = df.drop(columns=["fields_json"])
    return df


# --------------------------------------------------------------------------- #
# 3. 行业映射 / 板块成分 / 板块报价 / 指数成分 (防未来函数历史截面)
# --------------------------------------------------------------------------- #


def _empty_industry_df() -> pd.DataFrame:
    return _empty_df_with_cols(INDUSTRY_COLUMNS, {"trading_date": "datetime64[ns]"})


def _empty_block_members_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        BLOCK_MEMBER_COLUMNS, {"category": "int32", "trading_date": "datetime64[ns]"}
    )


def _empty_boards_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        BOARD_COLUMNS,
        {
            "market": "int32",
            "symbol_market": "int32",
            **{
                c: "float64"
                for c in (
                    "price", "rise_speed", "pre_close",
                    "symbol_price", "symbol_rise_speed", "symbol_pre_close",
                )
            },
            "trading_date": "datetime64[ns]",
        },
    )


def _empty_index_members_df() -> pd.DataFrame:
    return _empty_df_with_cols(
        INDEX_MEMBER_COLUMNS,
        {"price": "float64", "pre_close": "float64", "trading_date": "datetime64[ns]"},
    )


async def async_save_industry_history(
    *,
    date: str | date | datetime | int | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """下载 ``tdxhy.cfg`` 行业映射（通达信+申万）并按交易日归档到 ``dfs://tdx_meta.industry_history``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "industry_history", cfg)[:2]
            if ensure_tables
            else (cfg.meta_db, cfg.industry_table)
        )
        code_map = load_code_to_symbol_map(conn, cfg)
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            imap = await client.get_industry_map()
            td_ts = pd.Timestamp(trade_day)
            rows = [
                {
                    "symbol": infer_cn_symbol(code, code_map),
                    "code": str(code).strip(),
                    "tdx_industry": str(info.tdx_industry or "").strip(),
                    "sw_industry": str(info.sw_industry or "").strip(),
                    "trading_date": td_ts,
                }
                for code, info in imap.items()
            ]
            df = pd.DataFrame(rows, columns=list(INDUSTRY_COLUMNS)) if rows else _empty_industry_df()
            written = 0
            if not df.empty:
                delete_by_where(conn, db_path, tbl, f"trading_date = {ddb_date_literal(trade_day)}")
                written = append_dataframe(conn, db_path, tbl, df)

    return ExtraSyncStats(
        dataset="industry_history",
        db_path=db_path,
        table_name=tbl,
        target_count=len(df),
        rows_written=written,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_industry_history(**kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_industry_history`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_industry_history(**kwargs), has_external_td=has_td)


def get_industry_history(
    symbols: str | Sequence[str] | None = None,
    *,
    trading_date: str | date | datetime | int | None = None,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``industry_history`` 表读取行业映射历史截面。"""
    cfg = config or DdbConfig()
    extra = [f"trading_date = {ddb_date_literal(parse_trade_date(trading_date))}"] if trading_date is not None else []
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.meta_db,
            cfg.industry_table,
            _empty_industry_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            extra_conds=extra,
            order_cols=("trading_date", "symbol"),
            limit=limit,
        )


async def async_save_block_members(
    filenames: Sequence[str] = ("block_zs.dat", "block_gn.dat", "block_fg.dat"),
    *,
    date: str | date | datetime | int | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """下载通达信板块文件并按交易日快照写入 ``dfs://tdx_meta.block_members``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    failures: dict[str, str] = {}
    records: list[dict[str, Any]] = []

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "block_members", cfg)[:2]
            if ensure_tables
            else (cfg.meta_db, cfg.block_members_table)
        )
        code_map = load_code_to_symbol_map(conn, cfg)
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            td_ts = pd.Timestamp(trade_day)
            for fn in filenames:
                try:
                    blocks = await client.get_block_parsed(fn)
                    for blk in blocks:
                        for c in blk.codes:
                            code_str = str(c).strip()
                            if not code_str:
                                continue
                            records.append(
                                {
                                    "board_name": str(blk.name).strip(),
                                    "category": int(blk.category),
                                    "code": code_str,
                                    "symbol": infer_cn_symbol(code_str, code_map),
                                    "trading_date": td_ts,
                                }
                            )
                except Exception as exc:  # noqa: BLE001
                    failures[fn] = str(exc)

            df = (
                pd.DataFrame(records, columns=list(BLOCK_MEMBER_COLUMNS))
                if records
                else _empty_block_members_df()
            )
            if not df.empty:
                df = df.drop_duplicates(
                    subset=["board_name", "category", "symbol", "trading_date"], keep="last"
                ).reset_index(drop=True)
                delete_by_where(conn, db_path, tbl, f"trading_date = {ddb_date_literal(trade_day)}")
                written = append_dataframe(conn, db_path, tbl, df)
            else:
                written = 0

    return ExtraSyncStats(
        dataset="block_members",
        db_path=db_path,
        table_name=tbl,
        target_count=len(filenames),
        rows_written=written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_block_members(*args: Any, **kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_block_members`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_block_members(*args, **kwargs), has_external_td=has_td)


def get_block_members(
    *,
    board: str | None = None,
    category: int | None = None,
    symbols: str | Sequence[str] | None = None,
    trading_date: str | date | datetime | int | None = None,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``block_members`` 表读取历史板块成分归属。"""
    cfg = config or DdbConfig()
    extra: list[str] = []
    if board is not None:
        extra.append(f"board_name = {sql_string_literal(str(board).strip())}")
    if category is not None:
        extra.append(f"category = {int(category)}")
    if trading_date is not None:
        extra.append(f"trading_date = {ddb_date_literal(parse_trade_date(trading_date))}")
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.meta_db,
            cfg.block_members_table,
            _empty_block_members_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            extra_conds=extra,
            order_cols=("trading_date", "board_name", "symbol"),
            limit=limit,
        )


async def async_save_boards(
    kinds: Sequence[str] = ("industry", "concept", "style"),
    *,
    date: str | date | datetime | int | None = None,
    count: int = 10000,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """下载板块当日快照 ``get_boards`` 并写入 ``dfs://tdx_meta.boards``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    failures: dict[str, str] = {}
    rows: list[dict[str, Any]] = []

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "boards", cfg)[:2]
            if ensure_tables
            else (cfg.meta_db, cfg.boards_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            td_ts = pd.Timestamp(trade_day)
            for k in kinds:
                try:
                    items = await client.get_boards(kind=k, count=count)
                    for b in items:
                        sym = str(b.symbol or format_symbol(b.market, b.code)).strip()
                        rows.append(
                            {
                                "symbol": sym,
                                "market": int(b.market),
                                "code": str(b.code).strip(),
                                "name": str(b.name or "").strip(),
                                "kind": str(k).strip().lower(),
                                "price": float(b.price),
                                "rise_speed": float(b.rise_speed),
                                "pre_close": float(b.pre_close),
                                "symbol_market": int(b.symbol_market),
                                "symbol_code": str(b.symbol_code or "").strip(),
                                "symbol_name": str(b.symbol_name or "").strip(),
                                "symbol_price": float(b.symbol_price),
                                "symbol_rise_speed": float(b.symbol_rise_speed),
                                "symbol_pre_close": float(b.symbol_pre_close),
                                "trading_date": td_ts,
                            }
                        )
                except Exception as exc:  # noqa: BLE001
                    failures[k] = str(exc)

            df = pd.DataFrame(rows, columns=list(BOARD_COLUMNS)) if rows else _empty_boards_df()
            if not df.empty:
                df = df.drop_duplicates(subset=["symbol", "kind", "trading_date"], keep="last").reset_index(drop=True)
                delete_by_where(conn, db_path, tbl, f"trading_date = {ddb_date_literal(trade_day)}")
                written = append_dataframe(conn, db_path, tbl, df)
            else:
                written = 0

    return ExtraSyncStats(
        dataset="boards",
        db_path=db_path,
        table_name=tbl,
        target_count=len(kinds),
        rows_written=written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_boards(*args: Any, **kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_boards`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_boards(*args, **kwargs), has_external_td=has_td)


def get_boards(
    kind: str | None = None,
    *,
    symbols: str | Sequence[str] | None = None,
    trading_date: str | date | datetime | int | None = None,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``boards`` 表读取历史板块快照。"""
    cfg = config or DdbConfig()
    extra: list[str] = []
    if kind is not None and kind != "all":
        extra.append(f"kind = {sql_string_literal(str(kind).strip().lower())}")
    if trading_date is not None:
        extra.append(f"trading_date = {ddb_date_literal(parse_trade_date(trading_date))}")
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.meta_db,
            cfg.boards_table,
            _empty_boards_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            extra_conds=extra,
            order_cols=("trading_date", "symbol"),
            limit=limit,
        )


async def async_save_index_members(
    indexes: str | Sequence[str] = (
        "sh000016",
        "sh000300",
        "sh000905",
        "sh000852",
        "sz399006",
        "bj899050",
    ),
    *,
    date: str | date | datetime | int | None = None,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    use_cache: bool = False,
) -> ExtraSyncStats:
    """下载指数成分股 ``get_index_members`` 并按交易日快照写入 ``dfs://tdx_meta.index_members``。"""
    t0 = time.perf_counter()
    cfg = config or DdbConfig()
    idx_list = [indexes] if isinstance(indexes, str) else list(indexes)
    failures: dict[str, str] = {}
    rows: list[dict[str, Any]] = []
    written = 0

    with ddb_session(cfg, session) as conn:
        db_path, tbl = (
            ensure_extra_table(conn, "index_members", cfg)[:2]
            if ensure_tables
            else (cfg.meta_db, cfg.index_members_table)
        )
        async with tdx_client(td, cfg, use_cache=use_cache) as client:
            trade_day = await resolve_trade_date(client, date)
            td_ts = pd.Timestamp(trade_day)
            idx_syms: list[str] = []
            for idx in idx_list:
                try:
                    norm_idx = parse_symbol(idx)
                    idx_sym = norm_idx.text if not norm_idx.is_index else f"sh{norm_idx.code}"
                    idx_syms.append(idx_sym)
                    members = await client.get_index_members(idx)
                    for m in members:
                        m_sym = str(m.symbol or format_symbol(m.market, m.code)).strip()
                        rows.append(
                            {
                                "index_symbol": idx_sym,
                                "index_code": norm_idx.code,
                                "symbol": m_sym,
                                "code": str(m.code).strip(),
                                "name": str(m.name or "").strip(),
                                "price": float(m.price),
                                "pre_close": float(m.pre_close),
                                "trading_date": td_ts,
                            }
                        )
                except Exception as exc:  # noqa: BLE001
                    failures[str(idx)] = str(exc)

            df = (
                pd.DataFrame(rows, columns=list(INDEX_MEMBER_COLUMNS))
                if rows
                else _empty_index_members_df()
            )
            if not df.empty:
                df = df.drop_duplicates(
                    subset=["index_symbol", "symbol", "trading_date"], keep="last"
                ).reset_index(drop=True)
                delete_by_where(
                    conn,
                    db_path,
                    tbl,
                    f"trading_date = {ddb_date_literal(trade_day)} "
                    f"and index_symbol in {sql_string_list(idx_syms)}",
                )
                written = append_dataframe(conn, db_path, tbl, df)

    return ExtraSyncStats(
        dataset="index_members",
        db_path=db_path,
        table_name=tbl,
        target_count=len(idx_list),
        rows_written=written,
        failed_items=failures,
        elapsed_seconds=time.perf_counter() - t0,
    )


def save_index_members(*args: Any, **kwargs: Any) -> ExtraSyncStats:
    """同步版 :func:`async_save_index_members`。"""
    has_td = kwargs.get("td") is not None
    return run_async(lambda: async_save_index_members(*args, **kwargs), has_external_td=has_td)


def get_index_members(
    index: str | None = None,
    *,
    symbols: str | Sequence[str] | None = None,
    trading_date: str | date | datetime | int | None = None,
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    limit: int | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``index_members`` 表读取历史指数成分股清单。"""
    cfg = config or DdbConfig()
    extra: list[str] = []
    if index is not None:
        norm = parse_symbol(index)
        idx_sym = norm.text if not norm.is_index else f"sh{norm.code}"
        extra.append(f"index_symbol = {sql_string_literal(idx_sym)}")
    if trading_date is not None:
        extra.append(f"trading_date = {ddb_date_literal(parse_trade_date(trading_date))}")
    with ddb_session(cfg, session) as conn:
        return query_extra_table(
            conn,
            cfg.meta_db,
            cfg.index_members_table,
            _empty_index_members_df,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            extra_conds=extra,
            order_cols=("trading_date", "index_symbol", "symbol"),
            limit=limit,
        )


__all__ = [
    "async_save_block_members",
    "async_save_boards",
    "async_save_finance_snapshot",
    "async_save_financial_reports",
    "async_save_index_members",
    "async_save_industry_history",
    "get_block_members",
    "get_boards",
    "get_finance_snapshot",
    "get_financial_reports",
    "get_index_members",
    "get_industry_history",
    "save_block_members",
    "save_boards",
    "save_finance_snapshot",
    "save_financial_reports",
    "save_index_members",
    "save_industry_history",
]
