"""pytdxdata -> DolphinDB 数据下载与持久化工具包。"""
from __future__ import annotations

from ._progress import format_duration
from .config import (
    DAILY_PLUS_PERIODS,
    DAY_BAR_COLUMNS,
    DEFAULT_OTHER_CODES,
    FULL_MAX_BARS,
    MIN_BAR_COLUMNS,
    MINUTE_PERIODS,
    PERIOD_MAP,
    UNIVERSE_COLUMNS,
    VALID_DATA_TYPES,
    XDXR_COLUMNS,
    DdbConfig,
)
from .history_bar import BarSyncStats, async_save_history_bar, save_history_bar
from .query import apply_xdxr_adjust, get_bars
from .schema import (
    connect_ddb,
    create_tables,
    ddb_session,
    drop_databases,
    ensure_period_table,
    ensure_universe_table,
    ensure_xdxr_table,
    list_period_tables,
)
from .universe import (
    UniverseSyncResult,
    async_save_universe,
    classify_universe,
    get_universe,
    load_universe,
    save_universe,
)
from .xdxr import XdxrSyncStats, async_save_xdxr, load_xdxr, save_xdxr

__all__ = [
    "DAILY_PLUS_PERIODS",
    "DAY_BAR_COLUMNS",
    "DEFAULT_OTHER_CODES",
    "FULL_MAX_BARS",
    "MINUTE_PERIODS",
    "MIN_BAR_COLUMNS",
    "PERIOD_MAP",
    "UNIVERSE_COLUMNS",
    "VALID_DATA_TYPES",
    "XDXR_COLUMNS",
    "BarSyncStats",
    "DdbConfig",
    "Scheduler",
    "UniverseSyncResult",
    "XdxrSyncStats",
    "apply_xdxr_adjust",
    "async_save_history_bar",
    "async_save_universe",
    "async_save_xdxr",
    "classify_universe",
    "connect_ddb",
    "create_tables",
    "ddb_session",
    "drop_databases",
    "ensure_period_table",
    "ensure_universe_table",
    "ensure_xdxr_table",
    "format_duration",
    "get_bars",
    "get_universe",
    "list_period_tables",
    "load_universe",
    "load_xdxr",
    "save_history_bar",
    "save_universe",
    "save_xdxr",
    "sync_after_close",
]


def __getattr__(name: str) -> object:
    """延迟导出调度器符号，避免 ``python -m tdx_ddb.scheduler`` 触发 runpy 重复导入警告。"""
    if name in ("Scheduler", "sync_after_close"):
        from . import scheduler

        return getattr(scheduler, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
