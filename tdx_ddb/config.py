"""DolphinDB 同步配置与周期/字段常量。"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

from pytdxdata import Adjust, KlinePeriod

UNIVERSE_COLUMNS: tuple[str, ...] = (
    "market",
    "code",
    "name",
    "volunit",
    "decimal_point",
    "pre_close",
    "symbol",
    "kind",
)

DAY_BAR_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
    "trading_date",
)

MIN_BAR_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
    "datetime",
    "trading_date",
)

XDXR_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "date",
    "category",
    "name",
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

PERIOD_MAP: dict[str, KlinePeriod] = {p.name.lower(): p for p in KlinePeriod}

MINUTE_PERIODS: tuple[str, ...] = (
    "min_1",
    "min_3",
    "min_5",
    "min_15",
    "min_30",
    "min_60",
)

DAILY_PLUS_PERIODS: tuple[str, ...] = (
    "day",
    "week",
    "month",
    "season",
    "year",
    "year_alt",
)

# 全量下载时各周期的单标的最大拉取条数（std/mac 逐只路径遇短页会提前停止）
FULL_MAX_BARS: dict[KlinePeriod, int] = {
    KlinePeriod.MIN_1: 200_000,
    KlinePeriod.MIN_3: 150_000,
    KlinePeriod.MIN_5: 100_000,
    KlinePeriod.MIN_15: 60_000,
    KlinePeriod.MIN_30: 40_000,
    KlinePeriod.MIN_60: 30_000,
    KlinePeriod.DAY: 15_000,
    KlinePeriod.WEEK: 3_000,
    KlinePeriod.MONTH: 1_000,
    KlinePeriod.SEASON: 500,
    KlinePeriod.YEAR: 200,
    KlinePeriod.YEAR_ALT: 200,
}

VALID_DATA_TYPES: tuple[str, ...] = ("stock", "index", "etf", "other", "all")

DEFAULT_OTHER_CODES: tuple[str, ...] = ("880823",)

# 沪深 A 股标的分类前缀（与 notebook/save_history_bar.ipynb 保持一致）
SH_STOCK_PREFIXES: tuple[str, ...] = ("600", "601", "603", "605", "688", "689")
SZ_STOCK_PREFIXES: tuple[str, ...] = ("000", "001", "002", "003", "300", "301")
SH_INDEX_PREFIXES: tuple[str, ...] = ("000", "88", "999")
SZ_INDEX_PREFIXES: tuple[str, ...] = ("395", "399")
SH_ETF_PREFIXES: tuple[str, ...] = ("51", "52", "56", "58")
SZ_ETF_PREFIXES: tuple[str, ...] = ("158", "159")


def is_minute_period(period: str | KlinePeriod) -> bool:
    """判断周期是否需要存储分钟级 ``datetime`` 列。"""
    name = normalize_period_name(period)
    return name in MINUTE_PERIODS


def normalize_period_name(period: str | KlinePeriod) -> str:
    """将周期字符串或枚举统一转为表名（小写，如 ``min_1``、``day``）。"""
    if isinstance(period, KlinePeriod):
        return period.name.lower()
    if isinstance(period, int) and not isinstance(period, bool):
        return KlinePeriod(period).name.lower()
    key = str(period).strip().lower()
    if key not in PERIOD_MAP:
        valid = ", ".join(PERIOD_MAP.keys())
        raise ValueError(f"不支持的 K 线周期: {period!r}，可选: {valid}")
    return key


def parse_period(period: str | KlinePeriod) -> tuple[str, KlinePeriod]:
    """解析单个周期，返回 ``(表名, KlinePeriod)``。"""
    name = normalize_period_name(period)
    return name, PERIOD_MAP[name]


def parse_adjust(adjust: Adjust | str | int | None) -> Adjust:
    """解析复权参数（支持 ``Adjust`` 枚举或 ``none/qfq/hfq`` 字符串）。"""
    if adjust is None:
        return Adjust.NONE
    if isinstance(adjust, Adjust):
        return adjust
    if isinstance(adjust, int) and not isinstance(adjust, bool):
        return Adjust(adjust)
    key = str(adjust).strip().upper()
    try:
        return Adjust[key]
    except KeyError as exc:
        raise ValueError(
            f"不支持的复权方式: {adjust!r}，可选: none, qfq, hfq"
        ) from exc


def _env_str(name: str, default: str) -> str:
    return os.getenv(name, default)


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


@dataclass(slots=True)
class DdbConfig:
    """DolphinDB 与 pytdxdata 连接及库表配置（默认优先读取 TDX_DDB_* 环境变量）。"""

    host: str = field(default_factory=lambda: _env_str("TDX_DDB_HOST", "192.168.50.11"))
    port: int = field(default_factory=lambda: _env_int("TDX_DDB_PORT", 8848))
    user: str = field(default_factory=lambda: _env_str("TDX_DDB_USER", "admin"))
    password: str = field(default_factory=lambda: _env_str("TDX_DDB_PASSWORD", "123456"))
    meta_db: str = field(default_factory=lambda: _env_str("TDX_DDB_META_DB", "dfs://tdx_meta"))
    day_db: str = field(default_factory=lambda: _env_str("TDX_DDB_DAY_DB", "dfs://tdx_day"))
    min_db: str = field(default_factory=lambda: _env_str("TDX_DDB_MIN_DB", "dfs://tdx_min"))
    universe_table: str = field(default_factory=lambda: _env_str("TDX_DDB_UNIVERSE_TABLE", "universe"))
    xdxr_table: str = field(default_factory=lambda: _env_str("TDX_DDB_XDXR_TABLE", "xdxr"))
    cache_dir: str | None = field(
        default_factory=lambda: os.getenv("TDX_CACHE_DIR", "./tdx_cache") or None
    )

    @classmethod
    def from_env(cls) -> DdbConfig:
        """显式从环境变量构造配置（与默认构造行为一致）。"""
        return cls()

    def db_for_period(self, period: str | KlinePeriod) -> str:
        """根据周期返回对应的 DFS 数据库路径。"""
        return self.min_db if is_minute_period(period) else self.day_db
