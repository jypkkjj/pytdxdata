"""get_universe 下载、市场标识转换、标的分类与 DolphinDB 持久化。"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pandas as pd

from pytdxdata import TdxData
from pytdxdata.models import ExMarket, Market, SecurityInfo
from pytdxdata.symbols import ALL, market_targets, parse_symbol, parse_symbols

from ._helpers import (
    append_dataframe,
    run_async,
    sql_string_list,
    sql_string_literal,
    tdx_client,
    to_pandas_frame,
)
from ._progress import ProgressBar, format_duration
from .config import (
    DEFAULT_OTHER_CODES,
    SH_ETF_PREFIXES,
    SH_INDEX_PREFIXES,
    SH_STOCK_PREFIXES,
    SZ_ETF_PREFIXES,
    SZ_INDEX_PREFIXES,
    SZ_STOCK_PREFIXES,
    UNIVERSE_COLUMNS,
    VALID_DATA_TYPES,
    DdbConfig,
)
from .schema import _ddb_quote, ddb_session, ensure_universe_table

log = logging.getLogger(__name__)

_CN_MARKET_LABEL: dict[int, str] = {
    int(Market.SZ): "sz",
    int(Market.SH): "sh",
    int(Market.BJ): "bj",
}

_EX_MARKET_ALIAS: dict[int, str] = {
    int(ExMarket.HK_MAIN_BOARD): "hk",
    int(ExMarket.US_STOCK): "us",
    int(ExMarket.ZZ_FUTURES): "zz",
    int(ExMarket.DL_FUTURES): "dl",
    int(ExMarket.SH_FUTURES): "shf",
    int(ExMarket.CFFEX_FUTURES): "cffex",
    int(ExMarket.GZ_FUTURES): "gz",
}


@dataclass(slots=True)
class UniverseSyncResult:
    """``save_universe`` 执行结果摘要。"""

    markets: list[str]
    deleted_markets: list[str]
    rows: int
    created_table: bool
    elapsed_seconds: float = 0.0


def _market_label_from_target(mkt_id: int, channel: str) -> str:
    if channel == "cn":
        return _CN_MARKET_LABEL.get(int(mkt_id), str(mkt_id))
    alias = _EX_MARKET_ALIAS.get(int(mkt_id))
    if alias is not None:
        return alias
    try:
        return ExMarket(int(mkt_id)).name.lower()
    except ValueError:
        return str(mkt_id)


def market_label(
    symbol: str,
    market: int | str,
    channel: str | None = None,
) -> str:
    """将数字市场号 / symbol 规范为 ``'sh'``、``'sz'``、``'hk'`` 等易识别字符串。"""
    if isinstance(market, str):
        raw = market.strip().lower()
        if raw and not raw.isdigit():
            return raw
    sym = str(symbol or "").strip()
    if ":" in sym:
        head = sym.split(":", 1)[0].strip().lower()
        if head:
            return head
    if len(sym) >= 2 and sym[:2].isalpha():
        return sym[:2].lower()
    mkt_int = int(market)
    if channel is not None:
        return _market_label_from_target(mkt_int, channel)
    if mkt_int in _CN_MARKET_LABEL:
        return _CN_MARKET_LABEL[mkt_int]
    return _market_label_from_target(mkt_int, "ex")


def _normalize_markets(markets: str | Sequence[str] | None) -> tuple[list[str], bool]:
    """规范化 ``markets`` 参数，返回 ``(请求市场列表, 是否全市场替换)``。"""
    if markets is None:
        raw_list = ["sh", "sz"]
    elif isinstance(markets, str):
        raw_list = [markets]
    else:
        raw_list = [str(m) for m in markets]

    cleaned: list[str] = []
    seen: set[str] = set()
    replace_all = False
    for m in raw_list:
        key = str(m).strip().lower()
        if not key or key == ALL:
            replace_all = True
            return [ALL], True
        # 提前校验市场参数合法性
        market_targets(key)
        if key not in seen:
            seen.add(key)
            cleaned.append(key)

    if not cleaned:
        raise ValueError("markets 不能为空")
    return cleaned, replace_all


def _universe_to_dataframe(
    rows: list[SecurityInfo] | Any,
    *,
    channel_hint: str | None = None,
) -> pd.DataFrame:
    """把 ``get_universe`` 的返回（dataclass 列表或 DataFrame）统一转换为写库 DataFrame。"""
    df_existing = to_pandas_frame(rows)
    if df_existing is not None:
        if df_existing.empty:
            return _empty_universe_df()
        df = df_existing.copy()
        for col in UNIVERSE_COLUMNS:
            if col not in df.columns:
                df[col] = ""
        df = df[list(UNIVERSE_COLUMNS)]
        df["market"] = [
            market_label(sym, mkt, channel=channel_hint)
            for sym, mkt in zip(df["symbol"], df["market"])
        ]
    else:
        items: list[SecurityInfo] = list(rows or [])
        if not items:
            return _empty_universe_df()
        records = [
            {
                "market": market_label(it.symbol, it.market, channel=channel_hint),
                "code": str(it.code).strip(),
                "name": str(it.name).strip(),
                "volunit": int(it.volunit),
                "decimal_point": int(it.decimal_point),
                "pre_close": float(it.pre_close),
                "symbol": str(it.symbol).strip(),
                "kind": str(it.kind or "").strip(),
            }
            for it in items
        ]
        df = pd.DataFrame(records, columns=list(UNIVERSE_COLUMNS))

    df["market"] = df["market"].astype(str).str.strip()
    df["code"] = df["code"].astype(str).str.strip()
    df["name"] = df["name"].fillna("").astype(str).str.strip()
    df["volunit"] = pd.to_numeric(df["volunit"], errors="coerce").fillna(0).astype("int32")
    df["decimal_point"] = (
        pd.to_numeric(df["decimal_point"], errors="coerce").fillna(2).astype("int32")
    )
    df["pre_close"] = pd.to_numeric(df["pre_close"], errors="coerce").fillna(0.0).astype("float64")
    df["symbol"] = df["symbol"].astype(str).str.strip()
    df["kind"] = df["kind"].fillna("").astype(str).str.strip()
    df = df.drop_duplicates(subset=["symbol"], keep="last").reset_index(drop=True)
    return df


def _empty_universe_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "market": pd.Series(dtype="object"),
            "code": pd.Series(dtype="object"),
            "name": pd.Series(dtype="object"),
            "volunit": pd.Series(dtype="int32"),
            "decimal_point": pd.Series(dtype="int32"),
            "pre_close": pd.Series(dtype="float64"),
            "symbol": pd.Series(dtype="object"),
            "kind": pd.Series(dtype="object"),
        }
    )


async def async_save_universe(
    markets: str | Sequence[str] | None = None,
    *,
    full_names: bool = True,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    show_progress: bool = True,
) -> UniverseSyncResult:
    """异步下载 ``get_universe`` 并覆盖写入 DolphinDB ``universe`` 表。

    参数:
        markets: 支持与 ``get_universe`` 一致的所有市场参数（如 ``['sh', 'sz']``、
            ``'sh'``、``['hk', 'us']``、``'all'``）；默认 ``['sh', 'sz']``。
        full_names: 是否补全 A 股完整名称（默认 ``True``，避免 8 字节 GBK 截断）。
        config: DolphinDB 与缓存配置。
        td: 可选外部已启动的 ``TdxData`` 实例。
        session: 可选外部已连接的 ``dolphindb.session``。
        ensure_tables: 写入前是否自动确保库表存在（默认 ``True``）。
        show_progress: 是否显示下载与写库进度条及总耗时（默认 ``True``）。
    """
    cfg = config or DdbConfig()
    req_markets, replace_all = _normalize_markets(markets)
    pbar = ProgressBar(
        "universe",
        len(req_markets) + 1,
        enabled=show_progress,
        unit="条",
    )

    frames: list[pd.DataFrame] = []
    target_labels: list[str] = []
    seen_labels: set[str] = set()

    async with tdx_client(td, cfg) as client:
        if replace_all:
            raw = await client.get_universe(ALL, full_names=full_names)
            df_all_part = _universe_to_dataframe(raw)
            frames.append(df_all_part)
            target_labels = [ALL]
            pbar.advance(1, rows=len(df_all_part))
        else:
            async def fetch_one(m: str) -> tuple[str, Any]:
                res = await client.get_universe(m, full_names=full_names)
                pbar.advance(1, rows=len(res))
                return m, res

            fetched = await asyncio.gather(*(fetch_one(m) for m in req_markets))
            for m, raw in fetched:
                targets = market_targets(m)
                ch_hint = targets[0][1] if len(targets) == 1 else None
                df_part = _universe_to_dataframe(raw, channel_hint=ch_hint)
                frames.append(df_part)
                for mkt_id, ch in targets:
                    lbl = _market_label_from_target(mkt_id, ch)
                    if lbl not in seen_labels:
                        seen_labels.add(lbl)
                        target_labels.append(lbl)

    df_all = (
        pd.concat(frames, ignore_index=True)
        if frames
        else _empty_universe_df()
    )
    if not df_all.empty:
        df_all = df_all.drop_duplicates(subset=["symbol"], keep="last").reset_index(drop=True)
        if not replace_all:
            for lbl in df_all["market"].unique():
                lbl_str = str(lbl).strip()
                if lbl_str and lbl_str not in seen_labels:
                    seen_labels.add(lbl_str)
                    target_labels.append(lbl_str)

    with ddb_session(cfg, session) as conn:
        created = False
        if ensure_tables:
            _, _, created = ensure_universe_table(conn, cfg)

        db_q = sql_string_literal(cfg.meta_db)
        tbl_q = sql_string_literal(cfg.universe_table)
        if replace_all:
            conn.run(f"pt = loadTable({db_q}, {tbl_q}); delete from pt")
        elif target_labels:
            vec = sql_string_list(target_labels)
            conn.run(
                f"pt = loadTable({db_q}, {tbl_q}); delete from pt where market in {vec}"
            )

        written = append_dataframe(conn, cfg.meta_db, cfg.universe_table, df_all)
        pbar.advance(1)

    elapsed = pbar.finish()
    log.info(
        "save_universe 完成: markets=%s, deleted=%s, rows=%d, elapsed=%s",
        req_markets,
        target_labels,
        written,
        format_duration(elapsed),
    )
    return UniverseSyncResult(
        markets=req_markets,
        deleted_markets=target_labels,
        rows=written,
        created_table=created,
        elapsed_seconds=elapsed,
    )


def save_universe(
    markets: str | Sequence[str] | None = None,
    *,
    full_names: bool = True,
    config: DdbConfig | None = None,
    td: TdxData | None = None,
    session: Any | None = None,
    ensure_tables: bool = True,
    show_progress: bool = True,
) -> UniverseSyncResult:
    """同步版 ``async_save_universe``，下载 ``get_universe`` 并替换对应市场的 DolphinDB 记录。"""
    return run_async(
        lambda: async_save_universe(
            markets=markets,
            full_names=full_names,
            config=config,
            td=td,
            session=session,
            ensure_tables=ensure_tables,
            show_progress=show_progress,
        ),
        has_external_td=td is not None,
    )


_UNIVERSE_DATA_TYPES: tuple[str, ...] = ("stock", "index", "etf", "all")


def _normalize_universe_frame(df: pd.DataFrame | None) -> pd.DataFrame:
    """规范化 ``universe`` DataFrame 的列序与数据类型。"""
    if df is None or df.empty:
        return _empty_universe_df()
    out = df.copy()
    for col in UNIVERSE_COLUMNS:
        if col not in out.columns:
            out[col] = ""
    out = out[list(UNIVERSE_COLUMNS)]
    out["market"] = out["market"].fillna("").astype(str).str.strip()
    out["code"] = out["code"].fillna("").astype(str).str.strip()
    out["name"] = out["name"].fillna("").astype(str).str.strip()
    out["volunit"] = pd.to_numeric(out["volunit"], errors="coerce").fillna(0).astype("int32")
    out["decimal_point"] = (
        pd.to_numeric(out["decimal_point"], errors="coerce").fillna(2).astype("int32")
    )
    out["pre_close"] = pd.to_numeric(out["pre_close"], errors="coerce").fillna(0.0).astype("float64")
    out["symbol"] = out["symbol"].fillna("").astype(str).str.strip()
    out["kind"] = out["kind"].fillna("").astype(str).str.strip()
    return out.reset_index(drop=True)


def _universe_market_labels(markets: str | Sequence[str] | None) -> list[str] | None:
    if markets is None:
        return None
    req_markets, replace_all = _normalize_markets(markets)
    if replace_all:
        return None
    labels: list[str] = []
    for m in req_markets:
        for mkt_id, ch in market_targets(m):
            labels.append(_market_label_from_target(mkt_id, ch))
    return list(dict.fromkeys(labels))


def _normalize_universe_data_types(data_types: str | Sequence[str]) -> list[str]:
    items = [data_types] if isinstance(data_types, str) else list(data_types)
    if not items:
        raise ValueError(
            f"data_types 不能为空，可选: {', '.join(_UNIVERSE_DATA_TYPES)}"
        )
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        key = str(item).strip().lower()
        if key not in _UNIVERSE_DATA_TYPES:
            raise ValueError(
                f"不支持的 data_types={item!r}，可选: {', '.join(_UNIVERSE_DATA_TYPES)}"
            )
        if key not in seen:
            seen.add(key)
            out.append(key)
    return out


def load_universe(
    markets: str | Sequence[str] | None = None,
    *,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB 读取 ``universe`` 代码表，可按 ``markets`` 过滤。"""
    cfg = config or DdbConfig()
    labels = _universe_market_labels(markets)
    with ddb_session(cfg, session) as conn:
        if not conn.existsTable(cfg.meta_db, cfg.universe_table):
            return _empty_universe_df()
        db_q = _ddb_quote(cfg.meta_db)
        tbl_q = _ddb_quote(cfg.universe_table)
        if not labels:
            sql = f"select * from loadTable({db_q}, {tbl_q})"
        else:
            vec = sql_string_list(labels)
            sql = f"select * from loadTable({db_q}, {tbl_q}) where market in {vec}"
        df = conn.run(sql)
        return df if isinstance(df, pd.DataFrame) else _empty_universe_df()


_ASSET_DATA_TYPES: tuple[str, ...] = ("stock", "index", "etf")


def _resolve_universe_filters(
    market: str | Sequence[str] | None,
    data_types: str | Sequence[str] | None,
) -> tuple[list[str] | None, list[str] | None]:
    """解析 ``get_universe`` 的 ``market``（兼容市场名与 ``stock/index/etf``）与 ``data_types``。"""
    explicit_types = (
        _normalize_universe_data_types(data_types)
        if data_types is not None
        else None
    )

    inferred_types: list[str] = []
    explicit_markets: list[str] = []
    has_all = False

    if market is not None:
        raw_items = [market] if isinstance(market, str) else list(market)
        if not raw_items:
            raise ValueError("market 不能为空")
        seen_types: set[str] = set()
        seen_markets: set[str] = set()
        for item in raw_items:
            key = str(item).strip().lower()
            if not key or key == ALL:
                has_all = True
                continue
            if key in _ASSET_DATA_TYPES:
                if key not in seen_types:
                    seen_types.add(key)
                    inferred_types.append(key)
            else:
                market_targets(key)
                if key not in seen_markets:
                    seen_markets.add(key)
                    explicit_markets.append(key)

    if explicit_types is None:
        types_norm = inferred_types or None
    elif not inferred_types:
        types_norm = explicit_types
    elif ALL in explicit_types:
        types_norm = inferred_types
    else:
        types_norm = [t for t in inferred_types if t in explicit_types]

    if has_all or market is None:
        labels: list[str] | None = None
    elif explicit_markets:
        labels = _universe_market_labels(explicit_markets)
    elif types_norm is not None and ALL not in types_norm:
        labels = ["sh", "sz"]
    else:
        labels = None

    if labels is None and types_norm is not None and ALL not in types_norm:
        labels = ["sh", "sz"]

    return labels, types_norm


def get_universe(
    market: str | Sequence[str] | None = None,
    *,
    data_types: str | Sequence[str] | None = None,
    symbols: str | Sequence[str] | None = None,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB ``universe`` 表读取代码清单，支持按市场、资产类别或标的过滤。

    参数:
        market: 市场或资产类别选择器 —— ``None`` / ``'all'`` 返回库中全部市场；
            支持市场名（如 ``'sh'``、``'sz'``、``'hk'``、``['sh', 'sz']``）、
            资产类别（``'stock'``、``'index'``、``'etf'``、``['stock', 'etf']``），
            以及两者混传（如 ``['sh', 'etf']`` 表示沪市 ETF）。
        data_types: 可选资产类别过滤（基于 :func:`classify_universe` 的沪深前缀规则），
            支持 ``'stock'``、``'index'``、``'etf'``、``'all'`` 或其组合。
        symbols: 可选标的过滤，支持单个（如 ``'sz000001'``）或序列（如 ``['sz000001', 'sh600000']``）。
        config: DolphinDB 连接与库表配置。
        session: 可选外部已连接的 ``dolphindb.session``。
    """
    labels, types_norm = _resolve_universe_filters(market, data_types)
    wanted_symbols = (
        [sym.text for sym in parse_symbols(symbols)]
        if symbols is not None
        else None
    )
    if types_norm is not None and len(types_norm) == 0:
        return _empty_universe_df()
    cfg = config or DdbConfig()

    with ddb_session(cfg, session) as conn:
        if not conn.existsTable(cfg.meta_db, cfg.universe_table):
            return _empty_universe_df()
        db_q = _ddb_quote(cfg.meta_db)
        tbl_q = _ddb_quote(cfg.universe_table)
        conds: list[str] = []
        if labels:
            conds.append(f"market in {sql_string_list(labels)}")
        if wanted_symbols:
            conds.append(f"symbol in {sql_string_list(wanted_symbols)}")
        where_sql = f" where {' and '.join(conds)}" if conds else ""
        sql = f"select * from loadTable({db_q}, {tbl_q}){where_sql}"
        raw = conn.run(sql)

    df = _normalize_universe_frame(raw if isinstance(raw, pd.DataFrame) else None)
    if types_norm is not None and ALL not in types_norm and not df.empty:
        groups = classify_universe(df, other_codes=())
        wanted: set[str] = set()
        for t in types_norm:
            wanted.update(groups[t])
        df = df[df["symbol"].isin(wanted)].reset_index(drop=True)
    return df if not df.empty else _empty_universe_df()


def classify_universe(
    df: pd.DataFrame,
    *,
    other_codes: Sequence[str] | None = None,
) -> dict[str, list[str]]:
    """按沪深代码前缀将 ``universe`` DataFrame 分类为 ``stock/index/etf/other/all``。

    与 ``notebook/save_history_bar.ipynb`` 中规则保持一致（并修正原 notebook 中深市 ETF 误拼沪市 ETF 的笔误）。
    """
    if df.empty:
        sh_df = df
        sz_df = df
    else:
        markets = df["market"].astype(str).str.lower()
        codes = df["code"].astype(str)
        sh_df = df[markets == "sh"]
        sz_df = df[markets == "sz"]

        sh_stocks = sh_df[codes.loc[sh_df.index].str.startswith(SH_STOCK_PREFIXES)]["symbol"]
        sz_stocks = sz_df[codes.loc[sz_df.index].str.startswith(SZ_STOCK_PREFIXES)]["symbol"]

        sh_indexes = sh_df[codes.loc[sh_df.index].str.startswith(SH_INDEX_PREFIXES)]["symbol"]
        sz_indexes = sz_df[codes.loc[sz_df.index].str.startswith(SZ_INDEX_PREFIXES)]["symbol"]

        sh_etfs = sh_df[codes.loc[sh_df.index].str.startswith(SH_ETF_PREFIXES)]["symbol"]
        sz_etfs = sz_df[codes.loc[sz_df.index].str.startswith(SZ_ETF_PREFIXES)]["symbol"]

        stock_syms = list(dict.fromkeys([*sh_stocks.tolist(), *sz_stocks.tolist()]))
        index_syms = list(dict.fromkeys([*sh_indexes.tolist(), *sz_indexes.tolist()]))
        etf_syms = list(dict.fromkeys([*sh_etfs.tolist(), *sz_etfs.tolist()]))
        return _pack_classified(stock_syms, index_syms, etf_syms, other_codes)

    return _pack_classified([], [], [], other_codes)


def _pack_classified(
    stock_syms: list[str],
    index_syms: list[str],
    etf_syms: list[str],
    other_codes: Sequence[str] | None,
) -> dict[str, list[str]]:
    raw_other = DEFAULT_OTHER_CODES if other_codes is None else other_codes
    other_syms = list(
        dict.fromkeys(str(c).strip() for c in raw_other if str(c).strip())
    )
    all_syms = list(
        dict.fromkeys([*stock_syms, *index_syms, *etf_syms, *other_syms])
    )
    return {
        "stock": stock_syms,
        "index": index_syms,
        "etf": etf_syms,
        "other": other_syms,
        "all": all_syms,
    }


def normalize_data_types(data_types: str | Sequence[str]) -> list[str]:
    """校验并规范化 ``data_types`` 参数（支持 ``stock/index/etf/other/all``）。"""
    items = [data_types] if isinstance(data_types, str) else list(data_types)
    if not items:
        raise ValueError(f"data_types 不能为空，可选: {', '.join(VALID_DATA_TYPES)}")

    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        key = str(item).strip().lower()
        if key not in VALID_DATA_TYPES:
            raise ValueError(
                f"不支持的数据类型: {item!r}，可选: {', '.join(VALID_DATA_TYPES)}"
            )
        if key not in seen:
            seen.add(key)
            out.append(key)
    return out


async def resolve_target_symbols(
    data_types: str | Sequence[str],
    *,
    other_codes: Sequence[str] | None,
    cfg: DdbConfig,
    client: TdxData,
    conn: Any,
    from_ddb_universe: bool,
    show_progress: bool = True,
    markets: str | Sequence[str] | None = None,
    symbols: str | Sequence[str] | None = None,
) -> list[str]:
    """根据 ``symbols``、``markets`` 或 ``data_types`` 解析并去重目标标的列表。"""
    if symbols is not None:
        parsed = parse_symbols([symbols] if isinstance(symbols, str) else list(symbols))
        return list(dict.fromkeys(s.text for s in parsed))

    if markets is not None:
        norm_markets, replace_all = _normalize_markets(markets)
        query_markets = ["all"] if replace_all else norm_markets
        df_uni = pd.DataFrame()
        if from_ddb_universe:
            df_uni = load_universe(None if replace_all else query_markets, config=cfg, session=conn)
        if df_uni.empty:
            if from_ddb_universe:
                await async_save_universe(
                    query_markets,
                    full_names=True,
                    config=cfg,
                    td=client,
                    session=conn,
                    ensure_tables=True,
                    show_progress=show_progress,
                )
                df_uni = load_universe(
                    None if replace_all else query_markets, config=cfg, session=conn
                )
            else:
                frames = [
                    _universe_to_dataframe(
                        await client.get_universe(None if m == ALL else m, full_names=False),
                        channel_hint="cn" if m in ("sh", "sz", "bj") else None,
                    )
                    for m in query_markets
                ]
                df_uni = pd.concat(frames, ignore_index=True) if frames else _empty_universe_df()
        raw_syms = [str(s).strip() for s in df_uni["symbol"].tolist() if str(s).strip()]
        if other_codes:
            raw_syms.extend(str(c).strip() for c in other_codes if str(c).strip())
        out: list[str] = []
        seen: set[str] = set()
        for sym in raw_syms:
            norm = parse_symbol(sym).text
            if norm not in seen:
                seen.add(norm)
                out.append(norm)
        return out

    types_norm = normalize_data_types(data_types)
    need_universe = any(t in ("stock", "index", "etf", "all") for t in types_norm)

    if need_universe:
        df_uni = pd.DataFrame()
        if from_ddb_universe:
            df_uni = load_universe(["sh", "sz"], config=cfg, session=conn)
        if df_uni.empty:
            if from_ddb_universe:
                await async_save_universe(
                    ["sh", "sz"],
                    full_names=True,
                    config=cfg,
                    td=client,
                    session=conn,
                    ensure_tables=True,
                    show_progress=show_progress,
                )
                df_uni = load_universe(["sh", "sz"], config=cfg, session=conn)
            else:
                sh_raw, sz_raw = await asyncio.gather(
                    client.get_universe("sh", full_names=False),
                    client.get_universe("sz", full_names=False),
                )
                df_uni = pd.concat(
                    [
                        _universe_to_dataframe(sh_raw, channel_hint="cn"),
                        _universe_to_dataframe(sz_raw, channel_hint="cn"),
                    ],
                    ignore_index=True,
                )
        groups = classify_universe(df_uni, other_codes=other_codes)
    else:
        groups = classify_universe(pd.DataFrame(), other_codes=other_codes)

    raw_syms: list[str] = []
    for dt_name in types_norm:
        raw_syms.extend(groups[dt_name])

    out: list[str] = []
    seen: set[str] = set()
    for sym in raw_syms:
        norm = parse_symbol(sym).text
        if norm not in seen:
            seen.add(norm)
            out.append(norm)
    return out
