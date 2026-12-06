"""内部通用工具：异步桥接、DataFrame 规范化、DolphinDB 批量写入。"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any

import dolphindb as ddb
import pandas as pd

from pytdxdata import TdxData

from .config import DdbConfig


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
        appender.append(chunk)
        written += len(chunk)
    return written
