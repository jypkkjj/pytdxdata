"""内部通用工具：异步桥接、DataFrame 规范化、DolphinDB 批量写入。"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

import dolphindb as ddb
import pandas as pd

from pytdxdata import TdxData
from pytdxdata.symbols import parse_symbols

from .config import DdbConfig

log = logging.getLogger(__name__)


@dataclass(slots=True)
class ExtraSyncStats:
    """扩展表数据同步统计结果。"""

    dataset: str
    db_path: str
    table_name: str
    target_count: int
    rows_written: int
    failed_items: dict[str, str] = field(default_factory=dict)
    elapsed_seconds: float = 0.0


def run_async[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    *,
    has_external_td: bool = False,
) -> T:
    """在同步入口中安全运行异步协程。

    - 无运行中的事件循环时，直接 ``asyncio.run``；
    - 已处于事件循环（如 Jupyter Notebook）且未复用外部 ``td`` 时，
      在独立工作线程内调用 ``asyncio.run``，避免与外层事件循环冲突；
    - 若已处于事件循环且复用了外部 ``td``，尝试走当前已打补丁的循环（如 ``nest_asyncio``），
      否则给出明确提示。
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro_factory())

    if not has_external_td:
        with ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(lambda: asyncio.run(coro_factory())).result()

    try:
        return loop.run_until_complete(coro_factory())
    except RuntimeError as exc:
        raise RuntimeError(
            "当前已有运行中的事件循环且传入了外部 TdxData 实例；"
            "请改用 `await async_save_...` 或不传 `td` 由函数内部管理连接。"
        ) from exc


@asynccontextmanager
async def tdx_client(
    td: TdxData | None,
    config: DdbConfig,
    *,
    use_cache: bool = True,
) -> AsyncIterator[TdxData]:
    """复用外部 ``TdxData``，或在退出时自动关闭内部创建的实例。"""
    if td is not None:
        yield td
        return
    cache_dir = config.cache_dir if use_cache else None
    async with TdxData(df=None, cache_dir=cache_dir) as client:
        yield client


def to_pandas_frame(data: Any) -> pd.DataFrame | None:
    """将 DataFrame 后端返回对象识别并转为 ``pandas.DataFrame``；若为 list 则返回 ``None``。"""
    if isinstance(data, pd.DataFrame):
        return data
    if hasattr(data, "to_pandas") and callable(data.to_pandas):
        return data.to_pandas()
    return None


def sql_string_literal(value: str) -> str:
    """生成 DolphinDB 字符串字面量。"""
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def sql_string_list(values: Sequence[str]) -> str:
    """生成 DolphinDB 字符串向量字面量，如 ``["sh","sz"]``。"""
    return "[" + ",".join(sql_string_literal(str(v)) for v in values) + "]"


def _is_chunk_lock_error(exc: BaseException) -> bool:
    msg = str(exc)
    return (
        "ChunkInTransaction" in msg
        or "RefId:S00002" in msg
        or "locked and in use by transaction" in msg
    )


def _run_with_chunk_lock_retry[T](fn: Callable[[], T], *, max_retries: int = 5) -> T:
    """遇到 DolphinDB 瞬时分区写锁 ``<ChunkInTransaction>`` 时退避重试。"""
    delay = 0.25
    for attempt in range(max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt >= max_retries or not _is_chunk_lock_error(exc):
                raise
            log.warning(
                "DolphinDB 分区暂时被事务锁定，%.2fs 后第 %d/%d 次重试: %s",
                delay,
                attempt + 1,
                max_retries,
                str(exc)[:120],
            )
            time.sleep(delay)
            delay = min(4.0, delay * 2)
    raise AssertionError("unreachable")


def append_dataframe(
    session: Any,
    db_path: str,
    table_name: str,
    df: pd.DataFrame,
    *,
    chunk_rows: int = 200_000,
) -> int:
    """分块将 DataFrame 写入 DolphinDB 分区表，返回写入总行数。"""
    if df.empty:
        return 0
    appender = ddb.TableAppender(
        db_path=db_path,
        table_name=table_name,
        conn=session,
        action="fitColumnType",
    )
    total = len(df)
    written = 0
    for start in range(0, total, max(1, chunk_rows)):
        chunk = df.iloc[start : start + chunk_rows]
        _run_with_chunk_lock_retry(lambda c=chunk: appender.append(c))
        written += len(chunk)
    return written


def parse_trade_date(val: str | date | datetime | int | None) -> date:
    """将日期字符串 / ``YYYYMMDD`` 整数 / ``date`` / ``datetime`` 转为 ``date``（默认今日）。"""
    if val is None:
        return datetime.now().date()  # noqa: DTZ005 - 全项目统一使用本地北京时间
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, int) and not isinstance(val, bool):
        text = f"{val:08d}"
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    text = str(val).strip()
    if text.isdigit() and len(text) == 8:
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    return pd.Timestamp(text).date()


def date_to_ymd(d: date) -> int:
    """将 ``date`` 转为 ``YYYYMMDD`` 整数。"""
    return d.year * 10000 + d.month * 100 + d.day


def ddb_date_literal(d: date) -> str:
    """生成 DolphinDB ``DATE`` 字面量，如 ``2026.12.08``。"""
    return d.strftime("%Y.%m.%d")


async def resolve_trade_date(
    client: TdxData,
    trade_date: str | date | datetime | int | None,
) -> date:
    """若未指定日期，优先从服务端 ``get_server_info().date`` 获取最新交易日，失败则取本地当日。"""
    if trade_date is not None:
        return parse_trade_date(trade_date)
    try:
        info = await client.get_server_info()
        ymd = int(getattr(info, "date", 0) or 0)
        if 19900101 <= ymd <= 20991231:
            return parse_trade_date(ymd)
    except Exception as exc:  # noqa: BLE001 - 无法获取服务器交易日时退回本地日期
        log.debug("获取服务端交易日失败，回退本地当日: %s", exc)
    return datetime.now().date()  # noqa: DTZ005 - 全项目统一使用本地北京时间


def delete_by_where(
    conn: Any,
    db_path: str,
    table_name: str,
    where_sql: str,
) -> None:
    """按条件幂等清理分区表中的旧记录（用于无去重键表或同日重刷）。"""
    if not conn.existsTable(db_path, table_name):
        return
    db_q = sql_string_literal(db_path)
    tbl_q = sql_string_literal(table_name)
    clause = f" where {where_sql}" if where_sql else ""
    sql = f"pt = loadTable({db_q}, {tbl_q}); delete from pt{clause}"
    _run_with_chunk_lock_retry(lambda: conn.run(sql))


def query_extra_table(
    conn: Any,
    db_path: str,
    table_name: str,
    empty_factory: Callable[[], pd.DataFrame],
    *,
    symbols: str | Sequence[str] | None = None,
    symbol_col: str = "symbol",
    start_date: str | date | datetime | int | None = None,
    end_date: str | date | datetime | int | None = None,
    date_col: str = "trading_date",
    extra_conds: Sequence[str] = (),
    order_cols: Sequence[str] = (),
    limit: int | None = None,
) -> pd.DataFrame:
    """通用 DolphinDB 扩展表读取函数。"""
    if not conn.existsTable(db_path, table_name):
        return empty_factory()

    conds: list[str] = list(extra_conds)
    if symbols is not None:
        sym_list = [
            s.text
            for s in parse_symbols([symbols] if isinstance(symbols, str) else list(symbols))
        ]
        sym_list = list(dict.fromkeys(sym_list))
        if not sym_list:
            return empty_factory()
        conds.append(f"{symbol_col} in {sql_string_list(sym_list)}")
    if start_date is not None:
        conds.append(f"{date_col} >= {ddb_date_literal(parse_trade_date(start_date))}")
    if end_date is not None:
        conds.append(f"{date_col} <= {ddb_date_literal(parse_trade_date(end_date))}")

    db_q = sql_string_literal(db_path)
    tbl_q = sql_string_literal(table_name)
    where_sql = f" where {' and '.join(conds)}" if conds else ""
    order_sql = f" order by {', '.join(order_cols)}" if order_cols else ""
    limit_sql = f" limit {int(limit)}" if limit is not None and int(limit) > 0 else ""
    sql = f"select * from loadTable({db_q}, {tbl_q}){where_sql}{order_sql}{limit_sql}"
    df = conn.run(sql)
    if not isinstance(df, pd.DataFrame) or df.empty:
        return empty_factory()
    return df.reset_index(drop=True)


def cn_only_symbols(symbols: Sequence[str]) -> list[str]:
    """过滤保留 A 股标的代码（用于仅支持 A 股的 MAC/标准接口）。"""
    out: list[str] = []
    seen: set[str] = set()
    for s in parse_symbols(list(symbols)):
        if not s.is_ex and s.text not in seen:
            seen.add(s.text)
            out.append(s.text)
    return out


def infer_cn_symbol(code: str, code_map: dict[str, str] | None = None) -> str:
    """将 6 位裸代码转为带市场前缀的标的代码（优先查 universe 映射，缺失按号段推断）。"""
    c = str(code).strip()
    if not c:
        return ""
    if code_map and c in code_map:
        return code_map[c]
    if c.startswith(("6", "5", "9", "7", "11")):
        return f"sh{c}"
    if c.startswith(("4", "8", "92")):
        return f"bj{c}" if c.startswith(("43", "83", "87", "92")) else f"sh{c}"
    return f"sz{c}"


def load_code_to_symbol_map(conn: Any, cfg: DdbConfig) -> dict[str, str]:
    """从 DolphinDB ``universe`` 表加载 ``{code: symbol}`` 映射（沪深 A 股优先）。"""
    if not conn.existsTable(cfg.meta_db, cfg.universe_table):
        return {}
    db_q = sql_string_literal(cfg.meta_db)
    tbl_q = sql_string_literal(cfg.universe_table)
    df = conn.run(
        f'select code, symbol from loadTable({db_q}, {tbl_q}) where market in ["sh","sz","bj"]'
    )
    if not isinstance(df, pd.DataFrame) or df.empty:
        return {}
    return {
        str(c).strip(): str(s).strip()
        for c, s in zip(df["code"], df["symbol"])
        if str(c).strip() and str(s).strip()
    }
