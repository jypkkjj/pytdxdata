"""DolphinDB 同步配置与周期/字段常量。"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

from pytdxdata import Adjust, KlinePeriod
from pytdxdata.models import ExMarket, Market
from pytdxdata.symbols import parse_symbol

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

FUT_DAY_BAR_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
    "settle",
    "position",
    "trading_date",
)

FUT_MIN_BAR_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
    "settle",
    "position",
    "datetime",
    "trading_date",
)

TICKS_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "price",
    "vol",
    "trade_count",
    "bs_flag",
    "trade_count_available",
    "zengcang",
    "momentum",
    "time",
    "datetime",
    "trading_date",
)

AUCTION_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "time",
    "price",
    "matched",
    "unmatched",
    "datetime",
    "trading_date",
)

MINUTES_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "price",
    "vol",
    "avg_price",
    "momentum",
    "datetime",
    "trading_date",
)

CAPITAL_FLOW_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "main_buy",
    "main_sell",
    "retail_buy",
    "retail_sell",
    "buy5",
    "sell5",
    "big5",
    "mid5",
    "trading_date",
)

SNAPSHOT_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "name",
    "date_int",
    "time_int",
    "activity",
    "pre_close",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
    "turnover",
    "avg_price",
    "trading_date",
)

UNUSUAL_COLUMNS: tuple[str, ...] = (
    "symbol",
    "market",
    "code",
    "name",
    "event_type",
    "desc",
    "value",
    "time",
    "datetime",
    "trading_date",
)

INDEX_TRADE_STAT_COLUMNS: tuple[str, ...] = (
    "symbol",
    "time",
    "volume",
    "trade_count",
    "amount",
    "member_count",
    "active_members",
    "trade_count_members",
    "datetime",
    "trading_date",
)

FINANCE_SNAPSHOT_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "trading_date",
    "updated_date",
    "ipo_date",
    "liutong_guben",
    "zong_guben",
    "guojia_gu",
    "faqiren_faren_gu",
    "faren_gu",
    "b_gu",
    "h_gu",
    "zhigong_gu",
    "province",
    "industry",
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

FINANCIAL_REPORT_COLUMNS: tuple[str, ...] = (
    "symbol",
    "market",
    "code",
    "report_date",
    "field_count",
    "fields_json",
)

FINANCIAL_FILE_COLUMNS: tuple[str, ...] = (
    "filename",
    "hash",
    "filesize",
    "report_date",
    "row_count",
    "synced_at",
)

INDUSTRY_COLUMNS: tuple[str, ...] = (
    "symbol",
    "code",
    "tdx_industry",
    "sw_industry",
    "trading_date",
)

BLOCK_MEMBER_COLUMNS: tuple[str, ...] = (
    "board_name",
    "category",
    "code",
    "symbol",
    "trading_date",
)

BOARD_COLUMNS: tuple[str, ...] = (
    "symbol",
    "market",
    "code",
    "name",
    "kind",
    "price",
    "rise_speed",
    "pre_close",
    "symbol_market",
    "symbol_code",
    "symbol_name",
    "symbol_price",
    "symbol_rise_speed",
    "symbol_pre_close",
    "trading_date",
)

INDEX_MEMBER_COLUMNS: tuple[str, ...] = (
    "index_symbol",
    "index_code",
    "symbol",
    "code",
    "name",
    "price",
    "pre_close",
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

# EX 衍生品（期货/期权）市场集合：K 线含 settle / position 列并写入 fut_<period> 表
DERIVATIVE_EX_MARKETS: frozenset[int] = frozenset({
    int(ExMarket.ZZ_FUTURES_OPTION),
    int(ExMarket.DL_FUTURES_OPTION),
    int(ExMarket.SH_FUTURES_OPTION),
    int(ExMarket.CFFEX_OPTION),
    int(ExMarket.SH_STOCK_OPTION),
    int(ExMarket.SZ_STOCK_OPTION),
    int(ExMarket.COMEX_FUTURES),
    int(ExMarket.NYMEX_FUTURES),
    int(ExMarket.CBOT_FUTURES),
    int(ExMarket.HK_FINANCIAL_FUTURES),
    int(ExMarket.HK_FINANCIAL_OPTIONS),
    int(ExMarket.HK_STOCK_FUTURES),
    int(ExMarket.HK_STOCK_OPTIONS),
    int(ExMarket.ZZ_FUTURES),
    int(ExMarket.DL_FUTURES),
    int(ExMarket.SH_FUTURES),
    int(ExMarket.FUTURES_INDEX),
    int(ExMarket.SH_GOLD),
    int(ExMarket.CFFEX_FUTURES),
    int(ExMarket.MAIN_FUTURES_CONTRACT),
    int(ExMarket.GZ_ARBITRAGE_FUTURES),
    int(ExMarket.GZ_FUTURES),
    int(ExMarket.GZ_OPTIONS),
})

# 港股主板/基金等 K 线 vol 单位为手（100 股）；可转债前缀为手（10 张）
HK_LOT_MARKETS: frozenset[int] = frozenset({
    int(ExMarket.HK_MAIN_BOARD),
    int(ExMarket.HK_FUND),
    int(ExMarket.HK_STOCK_GGT),
    int(ExMarket.HK_DARK_POOL),
})
CN_CB_PREFIXES: tuple[str, ...] = ("110", "111", "113", "118", "123", "127", "128", "132")


def is_derivative_market(market: int) -> bool:
    """判断扩展市场号是否属于期货/期权等衍生品（含 ``settle`` / ``position``）。"""
    return int(market) in DERIVATIVE_EX_MARKETS


def is_derivative_symbol(symbol: str) -> bool:
    """判断标的代码是否属于期货/期权衍生品。"""
    sym = parse_symbol(symbol)
    return sym.is_ex and is_derivative_market(sym.market)


def futures_table_name(period: str | KlinePeriod) -> str:
    """返回衍生品对应的 K 线表名，如 ``fut_day`` / ``fut_min_1``。"""
    return f"fut_{normalize_period_name(period)}"


def vol_unit_multiplier(symbol: str) -> float:
    """返回将 K 线 ``vol`` 统一折算为股/张的乘数（港股主板×100、转债×10、其余×1）。"""
    sym = parse_symbol(symbol)
    if sym.is_ex:
        return 100.0 if sym.market in HK_LOT_MARKETS else 1.0
    if sym.market in (int(Market.SH), int(Market.SZ)) and sym.code.startswith(CN_CB_PREFIXES):
        return 10.0
    return 1.0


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
    tick_db: str = field(default_factory=lambda: _env_str("TDX_DDB_TICK_DB", "dfs://tdx_tick"))
    universe_table: str = field(default_factory=lambda: _env_str("TDX_DDB_UNIVERSE_TABLE", "universe"))
    xdxr_table: str = field(default_factory=lambda: _env_str("TDX_DDB_XDXR_TABLE", "xdxr"))
    ticks_table: str = field(default_factory=lambda: _env_str("TDX_DDB_TICKS_TABLE", "ticks"))
    auction_table: str = field(default_factory=lambda: _env_str("TDX_DDB_AUCTION_TABLE", "auction"))
    minutes_table: str = field(default_factory=lambda: _env_str("TDX_DDB_MINUTES_TABLE", "minutes"))
    capital_flow_table: str = field(default_factory=lambda: _env_str("TDX_DDB_CAPITAL_FLOW_TABLE", "capital_flow"))
    daily_snapshot_table: str = field(default_factory=lambda: _env_str("TDX_DDB_SNAPSHOT_TABLE", "daily_snapshot"))
    unusual_table: str = field(default_factory=lambda: _env_str("TDX_DDB_UNUSUAL_TABLE", "unusual_events"))
    index_trade_stats_table: str = field(default_factory=lambda: _env_str("TDX_DDB_INDEX_STATS_TABLE", "index_trade_stats"))
    finance_snapshot_table: str = field(default_factory=lambda: _env_str("TDX_DDB_FINANCE_TABLE", "finance_snapshot"))
    financial_reports_table: str = field(default_factory=lambda: _env_str("TDX_DDB_FINANCIAL_REPORTS_TABLE", "financial_reports"))
    financial_files_table: str = field(default_factory=lambda: _env_str("TDX_DDB_FINANCIAL_FILES_TABLE", "financial_files"))
    industry_table: str = field(default_factory=lambda: _env_str("TDX_DDB_INDUSTRY_TABLE", "industry_history"))
    block_members_table: str = field(default_factory=lambda: _env_str("TDX_DDB_BLOCK_MEMBERS_TABLE", "block_members"))
    boards_table: str = field(default_factory=lambda: _env_str("TDX_DDB_BOARDS_TABLE", "boards"))
    index_members_table: str = field(default_factory=lambda: _env_str("TDX_DDB_INDEX_MEMBERS_TABLE", "index_members"))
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
