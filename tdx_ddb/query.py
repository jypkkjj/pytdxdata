"""从 DolphinDB 读取不复权 K 线并结合 ``xdxr`` 表计算前/后复权数据。"""
from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from typing import Any, Literal

import numpy as np
import pandas as pd

from pytdxdata import Adjust, KlinePeriod
from pytdxdata.symbols import parse_symbols

from ._helpers import sql_string_list, sql_string_literal
from .config import (
    DAY_BAR_COLUMNS,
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
from .history_bar import _empty_bars_df
from .schema import ddb_session

FqMode = Literal["tdx", "ratio"]

_VALID_FQ_MODES = ("tdx", "ratio")
_PRICE_COLS = ("open", "high", "low", "close")
_PRICE_XDXR_CATEGORIES = (1, 11)


def _normalize_fq_mode(fq_mode: str) -> FqMode:
    mode = str(fq_mode).strip().lower()
    if mode not in _VALID_FQ_MODES:
        raise ValueError(
            f"不支持的复权算法 fq_mode={fq_mode!r}，可选: 'tdx'（通达信精确复权）或 'ratio'（等比复权）"
        )
    return mode  # type: ignore[return-value]


def _parse_query_dt(val: str | date | datetime) -> tuple[pd.Timestamp, bool]:
    """解析查询起止时间，返回 ``(Timestamp, has_explicit_time)``。"""
    if isinstance(val, datetime):
        ts = pd.Timestamp(val)
        has_time = (
            val.hour != 0
            or val.minute != 0
            or val.second != 0
            or val.microsecond != 0
        )
        return ts, has_time
    if isinstance(val, date):
        return pd.Timestamp(val), False
    text = str(val).strip()
    ts = pd.Timestamp(text)
    has_time = (":" in text) or (
        ts.hour != 0 or ts.minute != 0 or ts.second != 0 or ts.microsecond != 0
    )
    return ts, has_time


def _build_time_cond(
    val: str | date | datetime,
    *,
    is_minute: bool,
    is_end: bool,
) -> str:
    """生成 DolphinDB 时间过滤条件；日期型端点对分钟表按整日过滤。"""
    ts, has_time = _parse_query_dt(val)
    op = "<=" if is_end else ">="
    if is_minute and has_time:
        return f"datetime {op} {ts.strftime('%Y.%m.%dT%H:%M:%S')}"
    return f"trading_date {op} {ts.strftime('%Y.%m.%d')}"


def _normalize_bars_frame(
    df: pd.DataFrame,
    *,
    is_minute: bool,
    include_derivatives: bool = False,
) -> pd.DataFrame:
    """规范化从 DolphinDB 读出的 K 线 DataFrame 列序与数据类型。"""
    if include_derivatives:
        target_cols = list(FUT_MIN_BAR_COLUMNS if is_minute else FUT_DAY_BAR_COLUMNS)
    else:
        target_cols = list(MIN_BAR_COLUMNS if is_minute else DAY_BAR_COLUMNS)
    if df is None or df.empty:
        return _empty_bars_df(is_minute, include_derivatives=include_derivatives)
    out = df.copy()
    num_cols = ["open", "high", "low", "close", "vol", "amount"]
    if include_derivatives:
        for extra in ("settle", "position"):
            if extra not in out.columns:
                out[extra] = float("nan")
        num_cols.extend(["settle", "position"])
    for col in num_cols:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
    out["symbol"] = out["symbol"].astype(str).str.strip()
    out["code"] = out["code"].astype(str).str.strip()
    if is_minute:
        out["datetime"] = pd.to_datetime(out["datetime"])
    out["trading_date"] = pd.to_datetime(out["trading_date"]).dt.normalize()
    return out[target_cols]


def _normalize_xdxr_events(xdxr_df: pd.DataFrame | None) -> pd.DataFrame:
    """提取影响价格的 ``xdxr`` 事件（仅 ``category in [1, 11]``）并按日排序。

    注意：``category == 12``（非流通股缩股）仅调整非流通股本，不改变二级市场价格。
    """
    cols = [
        "symbol",
        "date",
        "category",
        "fenhong",
        "peigujia",
        "songzhuangu",
        "peigu",
        "suogu",
    ]
    if xdxr_df is None or xdxr_df.empty:
        return pd.DataFrame(columns=cols)

    xd = xdxr_df.copy()
    xd["symbol"] = xd["symbol"].astype(str).str.strip()
    xd["date"] = pd.to_datetime(xd["date"], errors="coerce").dt.normalize()
    xd["category"] = pd.to_numeric(xd["category"], errors="coerce")
    xd = xd[xd["date"].notna() & xd["category"].isin(_PRICE_XDXR_CATEGORIES)].copy()
    if xd.empty:
        return pd.DataFrame(columns=cols)

    xd["category"] = xd["category"].astype(int)
    for num_col in ("fenhong", "peigujia", "songzhuangu", "peigu", "suogu"):
        if num_col in xd.columns:
            xd[num_col] = pd.to_numeric(xd[num_col], errors="coerce").fillna(0.0)
        else:
            xd[num_col] = 0.0
    return xd.sort_values(["symbol", "date", "category"], kind="mergesort").reset_index(
        drop=True
    )


def _event_linear_step(
    row: pd.Series,
    *,
    is_qfq: bool,
) -> tuple[float, float] | None:
    """计算单条除权事件对应的线性变换 ``(scale, offset)``：``P' = scale * P + offset``。"""
    cat = int(row["category"])
    if cat == 1:
        fh = float(row["fenhong"])
        pgj = float(row["peigujia"])
        szg = float(row["songzhuangu"])
        pg = float(row["peigu"])
        denom = 1.0 + szg + pg
        if denom <= 0.0:
            return None
        if is_qfq:
            return 1.0 / denom, (-fh + pg * pgj) / denom
        return denom, fh - pg * pgj

    if cat == 11:
        sg = float(row["suogu"])
        if sg <= 0.0:
            return None
        return (1.0 / sg, 0.0) if is_qfq else (sg, 0.0)

    return None


def _compute_tdx_affine_params(
    bar_dates: np.ndarray,
    events: pd.DataFrame,
    *,
    is_qfq: bool,
) -> tuple[np.ndarray, np.ndarray]:
    """生成单只标的每根 K 线对应的精确复权仿射系数 ``(a, b)``，使 ``P_adj = a * P + b``。"""
    n = len(bar_dates)
    a = np.ones(n, dtype=np.float64)
    b = np.zeros(n, dtype=np.float64)
    if n == 0 or events.empty:
        return a, b

    ev_dates = events["date"].to_numpy(dtype="datetime64[ns]")
    split_pos = np.searchsorted(bar_dates, ev_dates, side="left")

    cur_a = 1.0
    cur_b = 0.0
    if is_qfq:
        # 从最新事件倒推，将更早的事件复合进 suffix 变换: F(T(x)) = cur_a*(s*x + t) + cur_b
        cursor = n
        for idx in range(len(events) - 1, -1, -1):
            step = _event_linear_step(events.iloc[idx], is_qfq=True)
            if step is None:
                continue
            pos = int(split_pos[idx])
            if pos < cursor:
                a[pos:cursor] = cur_a
                b[pos:cursor] = cur_b
                cursor = pos
            s, t = step
            cur_a, cur_b = cur_a * s, cur_a * t + cur_b
        if cursor > 0:
            a[:cursor] = cur_a
            b[:cursor] = cur_b
    else:
        # 从最早事件正推，将更新的事件逆变换复合进 prefix 变换: G(U(x)) = cur_a*(u*x + v) + cur_b
        cursor = 0
        for idx in range(len(events)):
            step = _event_linear_step(events.iloc[idx], is_qfq=False)
            if step is None:
                continue
            pos = int(split_pos[idx])
            if pos > cursor:
                a[cursor:pos] = cur_a
                b[cursor:pos] = cur_b
                cursor = pos
            u, v = step
            cur_a, cur_b = cur_a * u, cur_a * v + cur_b
        if cursor < n:
            a[cursor:] = cur_a
            b[cursor:] = cur_b

    return a, b


def _compute_ratio_factors(
    bar_dates: np.ndarray,
    events: pd.DataFrame,
    ref_dates: np.ndarray,
    ref_closes: np.ndarray,
    *,
    is_qfq: bool,
) -> np.ndarray:
    """计算等比复权因子向量 ``factor``，使 ``P_adj = factor * P``。"""
    n = len(bar_dates)
    factors = np.ones(n, dtype=np.float64)
    if n == 0 or events.empty or len(ref_dates) == 0:
        return factors

    ev_dates = events["date"].to_numpy(dtype="datetime64[ns]")
    split_pos = np.searchsorted(bar_dates, ev_dates, side="left")
    ref_pos = np.searchsorted(ref_dates, ev_dates, side="left")

    mults: list[float] = []
    valid_pos: list[int] = []
    for idx in range(len(events)):
        rp = int(ref_pos[idx])
        if rp <= 0:
            continue
        prev_close = float(ref_closes[rp - 1])
        if not np.isfinite(prev_close) or prev_close <= 0.0:
            continue
        step = _event_linear_step(events.iloc[idx], is_qfq=True)
        if step is None:
            continue
        s, t = step
        ex_prev_close = s * prev_close + t
        if not np.isfinite(ex_prev_close) or ex_prev_close <= 0.0:
            continue
        ratio = ex_prev_close / prev_close if is_qfq else prev_close / ex_prev_close
        mults.append(ratio)
        valid_pos.append(int(split_pos[idx]))

    if not mults:
        return factors

    cur = 1.0
    if is_qfq:
        cursor = n
        for pos, ratio in reversed(list(zip(valid_pos, mults))):
            if pos < cursor:
                factors[pos:cursor] = cur
                cursor = pos
            cur *= ratio
        if cursor > 0:
            factors[:cursor] = cur
    else:
        cursor = 0
        for pos, ratio in zip(valid_pos, mults):
            if pos > cursor:
                factors[cursor:pos] = cur
                cursor = pos
            cur *= ratio
        if cursor < n:
            factors[cursor:] = cur

    return factors


def apply_xdxr_adjust(
    bars_df: pd.DataFrame,
    xdxr_df: pd.DataFrame | None,
    adjust: Adjust | str | int = Adjust.QFQ,
    *,
    first_dates: dict[str, pd.Timestamp] | None = None,
    ref_daily_df: pd.DataFrame | None = None,
    fq_mode: FqMode = "tdx",
    round_digits: int | None = None,
) -> pd.DataFrame:
    """结合不复权 K 线 ``bars_df`` 与 ``xdxr_df`` 在本地计算前复权或后复权结果。

    参数:
        bars_df: 不复权 K 线 DataFrame（须包含 ``symbol``、``trading_date``、``open/high/low/close``）。
        xdxr_df: ``xdxr`` 除权除息 DataFrame（可为空）。
        adjust: 复权方式，支持 ``Adjust.NONE`` / ``Adjust.QFQ`` / ``Adjust.HFQ`` 或字符串。
        first_dates: 可选各标的上市/首根日线日期映射（用于 ``HFQ`` 过滤上市前占位事件）。
        ref_daily_df: 可选各标的不复权日线收盘价表（用于 ``fq_mode='ratio'`` 计算除权日前收）。
        fq_mode: ``'tdx'``（通达信精确递推复权，默认）或 ``'ratio'``（等比复权因子法）。
        round_digits: 可选价格保留小数位数（默认 ``None`` 保留完整 float64 精度）。
    """
    adj = parse_adjust(adjust)
    mode = _normalize_fq_mode(fq_mode)
    if bars_df is None or bars_df.empty:
        return bars_df.copy() if isinstance(bars_df, pd.DataFrame) else pd.DataFrame()
    if adj == Adjust.NONE:
        return bars_df.copy()

    is_qfq = adj == Adjust.QFQ
    out = bars_df.copy()
    events_all = _normalize_xdxr_events(xdxr_df)
    if events_all.empty:
        return out

    ref_by_sym: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    if mode == "ratio" and ref_daily_df is not None and not ref_daily_df.empty:
        ref = ref_daily_df.copy()
        ref["symbol"] = ref["symbol"].astype(str).str.strip()
        ref["trading_date"] = pd.to_datetime(ref["trading_date"]).dt.normalize()
        ref["close"] = pd.to_numeric(ref["close"], errors="coerce")
        ref = ref.sort_values(["symbol", "trading_date"], kind="mergesort")
        for sym, grp in ref.groupby("symbol", sort=False):
            ref_by_sym[str(sym)] = (
                grp["trading_date"].to_numpy(dtype="datetime64[ns]"),
                grp["close"].to_numpy(dtype=np.float64),
            )

    events_by_sym = {
        str(sym): grp.reset_index(drop=True)
        for sym, grp in events_all.groupby("symbol", sort=False)
    }

    price_mat = out[list(_PRICE_COLS)].to_numpy(dtype=np.float64).copy()
    bar_dates_all = pd.to_datetime(out["trading_date"]).dt.normalize().to_numpy(
        dtype="datetime64[ns]"
    )

    for sym, idx in out.groupby("symbol", sort=False).groups.items():
        sym_str = str(sym)
        ev = events_by_sym.get(sym_str)
        if ev is None or ev.empty:
            continue

        pos_idx = np.asarray(list(idx), dtype=np.int64)
        sym_dates = bar_dates_all[pos_idx]
        # 确保单标的时间顺序（若外部传入未排序，按序索引计算再写回对应位置）
        if len(sym_dates) > 1 and np.any(sym_dates[1:] < sym_dates[:-1]):
            order = np.argsort(sym_dates, kind="mergesort")
            pos_idx = pos_idx[order]
            sym_dates = sym_dates[order]

        if not is_qfq:
            anchor = (
                pd.Timestamp(first_dates[sym_str]).normalize()
                if first_dates and sym_str in first_dates
                else pd.Timestamp(sym_dates[0]).normalize()
            )
            ev = ev[ev["date"] > anchor].reset_index(drop=True)
            if ev.empty:
                continue

        if mode == "tdx":
            a, b = _compute_tdx_affine_params(sym_dates, ev, is_qfq=is_qfq)
            price_mat[pos_idx] = price_mat[pos_idx] * a[:, None] + b[:, None]
        else:
            if sym_str in ref_by_sym:
                ref_dates, ref_closes = ref_by_sym[sym_str]
            else:
                # 退化场景（如测试未传日线）：直接用当前 K 线每交易日末收盘价作为参考
                tmp = pd.DataFrame(
                    {"d": sym_dates, "c": price_mat[pos_idx, 3]}
                ).drop_duplicates(subset=["d"], keep="last")
                ref_dates = tmp["d"].to_numpy(dtype="datetime64[ns]")
                ref_closes = tmp["c"].to_numpy(dtype=np.float64)
            fac = _compute_ratio_factors(
                sym_dates, ev, ref_dates, ref_closes, is_qfq=is_qfq
            )
            price_mat[pos_idx] = price_mat[pos_idx] * fac[:, None]

    if round_digits is not None:
        price_mat = np.round(price_mat, int(round_digits))
    out[list(_PRICE_COLS)] = price_mat
    return out


def _load_first_dates(
    conn: Any,
    cfg: DdbConfig,
    symbols: Sequence[str],
    fallback_df: pd.DataFrame,
) -> dict[str, pd.Timestamp]:
    """获取各标的在 DolphinDB 中的最早交易日，用于后复权锚定上市日。"""
    first_dates: dict[str, pd.Timestamp] = {}
    if conn.existsTable(cfg.day_db, "day"):
        db_q = sql_string_literal(cfg.day_db)
        syms_q = sql_string_list(symbols)
        sql = (
            f"select min(trading_date) as first_date from loadTable({db_q}, \"day\") "
            f"where symbol in {syms_q} group by symbol"
        )
        df_min = conn.run(sql)
        if isinstance(df_min, pd.DataFrame) and not df_min.empty:
            for _, row in df_min.iterrows():
                sym = str(row["symbol"]).strip()
                dt_val = pd.to_datetime(row["first_date"], errors="coerce")
                if sym and pd.notna(dt_val):
                    first_dates[sym] = dt_val.normalize()

    if not fallback_df.empty:
        for sym, dt_val in fallback_df.groupby("symbol")["trading_date"].min().items():
            sym_str = str(sym).strip()
            if sym_str not in first_dates and pd.notna(dt_val):
                first_dates[sym_str] = pd.Timestamp(dt_val).normalize()
    return first_dates


def _load_ratio_reference_closes(
    conn: Any,
    cfg: DdbConfig,
    symbols: Sequence[str],
) -> pd.DataFrame | None:
    """在 ``fq_mode='ratio'`` 时批量读取日线不复权收盘价，以便准确计算复权因子。"""
    if not conn.existsTable(cfg.day_db, "day"):
        return None
    db_q = sql_string_literal(cfg.day_db)
    syms_q = sql_string_list(symbols)
    sql = (
        f"select symbol, trading_date, close from loadTable({db_q}, \"day\") "
        f"where symbol in {syms_q} order by symbol, trading_date"
    )
    df = conn.run(sql)
    return df if isinstance(df, pd.DataFrame) and not df.empty else None


def _slice_tail_window(
    df: pd.DataFrame,
    symbols_order: Sequence[str],
    *,
    is_minute: bool,
    start: int,
    count: int | None,
    include_derivatives: bool = False,
) -> pd.DataFrame:
    """按 ``pytdxdata.TdxData.get_bars`` 口径排序并截取尾部的 ``[start, start+count)`` 窗口。"""
    time_col = "datetime" if is_minute else "trading_date"
    if df.empty:
        return df

    groups: list[pd.DataFrame] = []
    grouped = {str(sym): grp for sym, grp in df.groupby("symbol", sort=False)}
    for sym in symbols_order:
        grp = grouped.get(sym)
        if grp is None or grp.empty:
            continue
        grp = grp.sort_values(time_col, kind="mergesort")
        n = len(grp)
        end_idx = max(0, n - start)
        if count is None:
            beg_idx = 0
        else:
            beg_idx = max(0, n - start - count)
        if beg_idx < end_idx:
            groups.append(grp.iloc[beg_idx:end_idx])

    if not groups:
        return _empty_bars_df(is_minute, include_derivatives=include_derivatives)
    return pd.concat(groups, ignore_index=True)


def _load_bars_for_table(
    conn: Any,
    db_path: str,
    table_name: str,
    symbols_list: Sequence[str],
    *,
    is_minute: bool,
    include_derivatives: bool,
    start: int,
    count: int | None,
    start_date: str | date | datetime | None,
    end_date: str | date | datetime | None,
) -> pd.DataFrame:
    """从指定表（权益或衍生品 ``fut_*``）加载并切片 K 线数据。"""
    if not symbols_list or not conn.existsTable(db_path, table_name):
        return _empty_bars_df(is_minute, include_derivatives=include_derivatives)

    time_col = "datetime" if is_minute else "trading_date"
    db_q = sql_string_literal(db_path)
    tbl_q = sql_string_literal(table_name)
    syms_q = sql_string_list(symbols_list)

    if start_date is not None or end_date is not None:
        conds = [f"symbol in {syms_q}"]
        if start_date is not None:
            conds.append(_build_time_cond(start_date, is_minute=is_minute, is_end=False))
        if end_date is not None:
            conds.append(_build_time_cond(end_date, is_minute=is_minute, is_end=True))
        where_sql = " and ".join(conds)
        sql = (
            f"select * from loadTable({db_q}, {tbl_q}) "
            f"where {where_sql} order by symbol, {time_col}"
        )
        raw_df = conn.run(sql)
        bars_df = _normalize_bars_frame(
            raw_df, is_minute=is_minute, include_derivatives=include_derivatives
        )
        return _slice_tail_window(
            bars_df,
            symbols_list,
            is_minute=is_minute,
            start=0,
            count=None,
            include_derivatives=include_derivatives,
        )

    if count is not None:
        limit_n = start + count
        sql = (
            f"select * from loadTable({db_q}, {tbl_q}) "
            f"where symbol in {syms_q} "
            f"context by symbol csort {time_col} desc limit {limit_n}"
        )
        raw_df = conn.run(sql)
        bars_df = _normalize_bars_frame(
            raw_df, is_minute=is_minute, include_derivatives=include_derivatives
        )
        return _slice_tail_window(
            bars_df,
            symbols_list,
            is_minute=is_minute,
            start=start,
            count=count,
            include_derivatives=include_derivatives,
        )

    sql = (
        f"select * from loadTable({db_q}, {tbl_q}) "
        f"where symbol in {syms_q} order by symbol, {time_col}"
    )
    raw_df = conn.run(sql)
    bars_df = _normalize_bars_frame(
        raw_df, is_minute=is_minute, include_derivatives=include_derivatives
    )
    return _slice_tail_window(
        bars_df,
        symbols_list,
        is_minute=is_minute,
        start=start,
        count=None,
        include_derivatives=include_derivatives,
    )


def get_bars(
    symbols: str | Sequence[str],
    period: KlinePeriod | str | int = KlinePeriod.DAY,
    *,
    start: int = 0,
    count: int | None = None,
    adjust: Adjust | str | int = Adjust.NONE,
    start_date: str | date | datetime | None = None,
    end_date: str | date | datetime | None = None,
    fq_mode: FqMode = "tdx",
    round_digits: int | None = None,
    normalize_vol: bool = False,
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> pd.DataFrame:
    """从 DolphinDB 读取不复权 K 线，并基于 ``xdxr`` 表按需计算前/后复权数据（自动支持港美股及期货）。"""
    if start < 0:
        raise ValueError(f"start 不能为负数: {start}")
    if count is not None and count < 0:
        raise ValueError(f"count 不能为负数: {count}")

    parsed_syms = parse_symbols(symbols)
    symbols_order: list[str] = []
    seen_syms: set[str] = set()
    cn_syms: list[str] = []
    for sym in parsed_syms:
        if sym.text not in seen_syms:
            seen_syms.add(sym.text)
            symbols_order.append(sym.text)
            if not sym.is_ex:
                cn_syms.append(sym.text)

    equity_syms = [s for s in symbols_order if not is_derivative_symbol(s)]
    fut_syms = [s for s in symbols_order if is_derivative_symbol(s)]
    has_fut = bool(fut_syms)

    table_name, _kp = parse_period(period)
    is_minute = is_minute_period(table_name)
    adj = parse_adjust(adjust)
    mode = _normalize_fq_mode(fq_mode)
    cfg = config or DdbConfig()
    db_path = cfg.day_db if not is_minute else cfg.min_db

    if not symbols_order:
        return _empty_bars_df(is_minute)
    if start_date is None and end_date is None and count == 0:
        return _empty_bars_df(is_minute, include_derivatives=has_fut)

    with ddb_session(cfg, session) as conn:
        parts: list[pd.DataFrame] = []
        if equity_syms:
            eq_df = _load_bars_for_table(
                conn,
                db_path,
                table_name,
                equity_syms,
                is_minute=is_minute,
                include_derivatives=False,
                start=start,
                count=count,
                start_date=start_date,
                end_date=end_date,
            )
            if not eq_df.empty:
                if has_fut:
                    eq_df = eq_df.copy()
                    eq_df["settle"] = float("nan")
                    eq_df["position"] = float("nan")
                    target_cols = list(
                        FUT_MIN_BAR_COLUMNS if is_minute else FUT_DAY_BAR_COLUMNS
                    )
                    eq_df = eq_df[target_cols]
                parts.append(eq_df)

        if fut_syms:
            fut_df = _load_bars_for_table(
                conn,
                db_path,
                futures_table_name(table_name),
                fut_syms,
                is_minute=is_minute,
                include_derivatives=True,
                start=start,
                count=count,
                start_date=start_date,
                end_date=end_date,
            )
            if not fut_df.empty:
                parts.append(fut_df)

        if not parts:
            return _empty_bars_df(is_minute, include_derivatives=has_fut)
        bars_df = parts[0] if len(parts) == 1 else pd.concat(parts, ignore_index=True)
        if len(parts) > 1:
            bars_df = _slice_tail_window(
                bars_df,
                symbols_order,
                is_minute=is_minute,
                start=0,
                count=None,
                include_derivatives=True,
            )

        if normalize_vol and not bars_df.empty:
            bars_df = bars_df.copy()
            bars_df["vol"] = bars_df["vol"] * bars_df["symbol"].map(vol_unit_multiplier)

        if bars_df.empty or adj == Adjust.NONE or not cn_syms:
            if round_digits is not None and not bars_df.empty:
                for col in _PRICE_COLS:
                    bars_df[col] = bars_df[col].round(int(round_digits))
            return bars_df

        if not conn.existsTable(cfg.meta_db, cfg.xdxr_table):
            if round_digits is not None:
                for col in _PRICE_COLS:
                    bars_df[col] = bars_df[col].round(int(round_digits))
            return bars_df

        meta_q = sql_string_literal(cfg.meta_db)
        xdxr_q = sql_string_literal(cfg.xdxr_table)
        cn_q = sql_string_list(cn_syms)
        xd_sql = (
            f"select * from loadTable({meta_q}, {xdxr_q}) "
            f"where symbol in {cn_q} and category in [1, 11] "
            f"order by symbol, date, category"
        )
        xdxr_df = conn.run(xd_sql)
        if not isinstance(xdxr_df, pd.DataFrame) or xdxr_df.empty:
            if round_digits is not None:
                for col in _PRICE_COLS:
                    bars_df[col] = bars_df[col].round(int(round_digits))
            return bars_df

        first_dates = (
            _load_first_dates(conn, cfg, cn_syms, bars_df)
            if adj == Adjust.HFQ
            else None
        )
        ref_daily_df = (
            _load_ratio_reference_closes(conn, cfg, cn_syms)
            if mode == "ratio" and (is_minute or start_date is not None or count is not None)
            else (bars_df if mode == "ratio" and not is_minute else None)
        )
        return apply_xdxr_adjust(
            bars_df,
            xdxr_df,
            adj,
            first_dates=first_dates,
            ref_daily_df=ref_daily_df,
            fq_mode=mode,
            round_digits=round_digits,
        )
