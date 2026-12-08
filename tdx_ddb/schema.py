"""DolphinDB 建库、建表与会话工具。"""
from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import dolphindb as ddb

from pytdxdata import KlinePeriod

from .config import (
    AUCTION_COLUMNS,
    BLOCK_MEMBER_COLUMNS,
    BOARD_COLUMNS,
    CAPITAL_FLOW_COLUMNS,
    DAILY_PLUS_PERIODS,
    FINANCE_SNAPSHOT_COLUMNS,
    FINANCIAL_FILE_COLUMNS,
    FINANCIAL_REPORT_COLUMNS,
    FUT_DAY_BAR_COLUMNS,
    FUT_MIN_BAR_COLUMNS,
    INDEX_MEMBER_COLUMNS,
    INDEX_TRADE_STAT_COLUMNS,
    INDUSTRY_COLUMNS,
    MINUTE_PERIODS,
    MINUTES_COLUMNS,
    PERIOD_MAP,
    SNAPSHOT_COLUMNS,
    TICKS_COLUMNS,
    UNUSUAL_COLUMNS,
    DdbConfig,
    futures_table_name,
    is_minute_period,
    normalize_period_name,
)


def connect_ddb(config: DdbConfig | None = None) -> ddb.session:
    """建立并返回一个已连接的 DolphinDB 会话。"""
    cfg = config or DdbConfig()
    session = ddb.session()
    ok = session.connect(cfg.host, int(cfg.port), cfg.user, cfg.password)
    if not ok:
        raise ConnectionError(
            f"连接 DolphinDB 失败: {cfg.host}:{cfg.port} (user={cfg.user})"
        )
    return session


@contextmanager
def ddb_session(
    config: DdbConfig | None = None,
    session: Any | None = None,
) -> Iterator[Any]:
    """复用外部传入的 session，或在退出时自动关闭新建 session。"""
    if session is not None:
        yield session
        return
    conn = connect_ddb(config)
    try:
        yield conn
    finally:
        conn.close()


def _ddb_quote(text: str) -> str:
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _ensure_meta_db(session: Any, cfg: DdbConfig) -> None:
    """确保元信息库 ``meta_db`` 存在（OLAP, HASH [SYMBOL, 4]）。"""
    if not session.existsDatabase(cfg.meta_db):
        db_literal = _ddb_quote(cfg.meta_db)
        session.run(
            f'database({db_literal}, HASH, [SYMBOL, 4], engine="OLAP")'
        )


def _ensure_meta_db_and_table(session: Any, cfg: DdbConfig) -> bool:
    """创建 ``universe`` 所在数据库与表，返回是否新建了表。"""
    db_literal = _ddb_quote(cfg.meta_db)
    tbl_literal = _ddb_quote(cfg.universe_table)
    _ensure_meta_db(session, cfg)
    if session.existsTable(cfg.meta_db, cfg.universe_table):
        return False
    session.run(
        f"""
        db = database({db_literal})
        schema = table(
            1:0,
            `market`code`name`volunit`decimal_point`pre_close`symbol`kind,
            [SYMBOL, SYMBOL, STRING, INT, INT, DOUBLE, SYMBOL, STRING]
        )
        db.createPartitionedTable(schema, {tbl_literal}, "market")
        """
    )
    return True


def _ensure_xdxr_db_and_table(session: Any, cfg: DdbConfig) -> bool:
    """创建 ``xdxr`` 除权除息宽表（OLAP 按 symbol HASH 分区），返回是否新建了表。"""
    db_literal = _ddb_quote(cfg.meta_db)
    tbl_literal = _ddb_quote(cfg.xdxr_table)
    _ensure_meta_db(session, cfg)
    if session.existsTable(cfg.meta_db, cfg.xdxr_table):
        return False
    session.run(
        f"""
        db = database({db_literal})
        schema = table(
            1:0,
            `symbol`code`date`category`name`fenhong`peigujia`songzhuangu`peigu`suogu`xingquanjia`fenshu`panqian_liutong`qian_zongguben`panhou_liutong`hou_zongguben,
            [SYMBOL, SYMBOL, DATE, INT, SYMBOL, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE]
        )
        db.createPartitionedTable(schema, {tbl_literal}, "symbol")
        """
    )
    return True


def _ensure_day_db(session: Any, cfg: DdbConfig) -> None:
    """确保日线及以上周期库 ``day_db`` 存在（RANGE 年分区, TSDB）。"""
    if not session.existsDatabase(cfg.day_db):
        db_literal = _ddb_quote(cfg.day_db)
        session.run(
            f"""
            yearRange = date(1985.01M + 12*0..80)
            database({db_literal}, RANGE, yearRange, engine="TSDB")
            """
        )


def _ensure_min_db(session: Any, cfg: DdbConfig) -> None:
    """确保分钟级周期库 ``min_db`` 存在（按月 + 标的哈希复合分区, TSDB）。"""
    if not session.existsDatabase(cfg.min_db):
        db_literal = _ddb_quote(cfg.min_db)
        session.run(
            f"""
            dbTime = database("", VALUE, 2005.01M..2050.01M)
            dbSym = database("", HASH, [SYMBOL, 20])
            database({db_literal}, COMPO, [dbTime, dbSym], engine="TSDB")
            """
        )


def _ensure_tick_db(session: Any, cfg: DdbConfig) -> None:
    """确保逐笔/集合竞价库 ``tick_db`` 存在（按日 + 标的哈希复合分区, TSDB）。"""
    if not session.existsDatabase(cfg.tick_db):
        db_literal = _ddb_quote(cfg.tick_db)
        session.run(
            f"""
            dbTime = database("", VALUE, 2020.01.01..2035.01.01)
            dbSym = database("", HASH, [SYMBOL, 20])
            database({db_literal}, COMPO, [dbTime, dbSym], engine="TSDB")
            """
        )


def _cols_literal(cols: Sequence[str]) -> str:
    return "`" + "`".join(cols)


def _ensure_olap_table(
    session: Any,
    db_path: str,
    table_name: str,
    cols: Sequence[str],
    types: Sequence[str],
    partition_col: str,
) -> bool:
    if session.existsTable(db_path, table_name):
        return False
    db_literal = _ddb_quote(db_path)
    tbl_literal = _ddb_quote(table_name)
    cols_lit = _cols_literal(cols)
    types_lit = ", ".join(types)
    session.run(
        f"""
        db = database({db_literal})
        schema = table(1:0, {cols_lit}, [{types_lit}])
        db.createPartitionedTable(schema, {tbl_literal}, {_ddb_quote(partition_col)})
        """
    )
    return True


def _ensure_tsdb_table(
    session: Any,
    db_path: str,
    table_name: str,
    cols: Sequence[str],
    types: Sequence[str],
    *,
    partition_cols: Sequence[str],
    sort_cols: Sequence[str],
    keep_duplicates: str = "LAST",
) -> bool:
    if session.existsTable(db_path, table_name):
        return False
    db_literal = _ddb_quote(db_path)
    tbl_literal = _ddb_quote(table_name)
    cols_lit = _cols_literal(cols)
    types_lit = ", ".join(types)
    part_lit = (
        _ddb_quote(partition_cols[0])
        if len(partition_cols) == 1
        else _cols_literal(partition_cols)
    )
    sort_lit = _cols_literal(sort_cols)
    session.run(
        f"""
        db = database({db_literal})
        schema = table(1:0, {cols_lit}, [{types_lit}])
        db.createPartitionedTable(
            table=schema,
            tableName={tbl_literal},
            partitionColumns={part_lit},
            sortColumns={sort_lit},
            keepDuplicates={keep_duplicates}
        )
        """
    )
    return True


def _ensure_day_db_and_table(
    session: Any,
    cfg: DdbConfig,
    table_name: str,
) -> bool:
    """创建日线及以上周期表（RANGE 年分区 + TSDB 去重），返回是否新建了表。"""
    _ensure_day_db(session, cfg)
    return _ensure_tsdb_table(
        session,
        cfg.day_db,
        table_name,
        ["symbol", "code", "open", "high", "low", "close", "vol", "amount", "trading_date"],
        ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATE"],
        partition_cols=["trading_date"],
        sort_cols=["symbol", "trading_date"],
        keep_duplicates="LAST",
    )


def _ensure_min_db_and_table(
    session: Any,
    cfg: DdbConfig,
    table_name: str,
) -> bool:
    """创建分钟周期表（按月 + 标的哈希复合分区 + TSDB 去重），返回是否新建了表。"""
    _ensure_min_db(session, cfg)
    return _ensure_tsdb_table(
        session,
        cfg.min_db,
        table_name,
        ["symbol", "code", "open", "high", "low", "close", "vol", "amount", "datetime", "trading_date"],
        ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATETIME", "DATE"],
        partition_cols=["datetime", "symbol"],
        sort_cols=["symbol", "datetime"],
        keep_duplicates="LAST",
    )


def ensure_futures_period_table(
    session: Any,
    period: str | KlinePeriod,
    config: DdbConfig | None = None,
) -> tuple[str, str, bool]:
    """确保衍生品（期货/期权）周期表 ``fut_<period>`` 存在（含 settle / position）。"""
    cfg = config or DdbConfig()
    table_name = futures_table_name(period)
    if is_minute_period(period):
        _ensure_min_db(session, cfg)
        created = _ensure_tsdb_table(
            session,
            cfg.min_db,
            table_name,
            FUT_MIN_BAR_COLUMNS,
            ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATETIME", "DATE"],
            partition_cols=["datetime", "symbol"],
            sort_cols=["symbol", "datetime"],
            keep_duplicates="LAST",
        )
        return cfg.min_db, table_name, created

    _ensure_day_db(session, cfg)
    created = _ensure_tsdb_table(
        session,
        cfg.day_db,
        table_name,
        FUT_DAY_BAR_COLUMNS,
        ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATE"],
        partition_cols=["trading_date"],
        sort_cols=["symbol", "trading_date"],
        keep_duplicates="LAST",
    )
    return cfg.day_db, table_name, created


_FINANCE_DOUBLE_COLS = len(FINANCE_SNAPSHOT_COLUMNS) - 7


def _extra_table_specs(cfg: DdbConfig) -> dict[str, dict[str, Any]]:
    """所有新增扩展表规格（单一真源，避免重复 DDL 样板）。"""
    finance_types = [
        "SYMBOL", "SYMBOL", "DATE", "INT", "INT",
        *["DOUBLE"] * 8, "INT", "INT",
        *["DOUBLE"] * (_FINANCE_DOUBLE_COLS - 8),
    ]
    return {
        "ticks": {
            "db": cfg.tick_db, "table": cfg.ticks_table, "ensure_db": _ensure_tick_db,
            "engine": "tsdb", "cols": TICKS_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "INT", "INT", "BOOL", "DOUBLE", "DOUBLE", "STRING", "DATETIME", "DATE"],
            "partition_cols": ["trading_date", "symbol"], "sort_cols": ["symbol", "datetime"], "keep": "ALL",
        },
        "auction": {
            "db": cfg.tick_db, "table": cfg.auction_table, "ensure_db": _ensure_tick_db,
            "engine": "tsdb", "cols": AUCTION_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "STRING", "DOUBLE", "LONG", "LONG", "DATETIME", "DATE"],
            "partition_cols": ["trading_date", "symbol"], "sort_cols": ["symbol", "datetime"], "keep": "ALL",
        },
        "minutes": {
            "db": cfg.min_db, "table": cfg.minutes_table, "ensure_db": _ensure_min_db,
            "engine": "tsdb", "cols": MINUTES_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATETIME", "DATE"],
            "partition_cols": ["datetime", "symbol"], "sort_cols": ["symbol", "datetime"], "keep": "LAST",
        },
        "index_trade_stats": {
            "db": cfg.min_db, "table": cfg.index_trade_stats_table, "ensure_db": _ensure_min_db,
            "engine": "tsdb", "cols": INDEX_TRADE_STAT_COLUMNS,
            "types": ["SYMBOL", "STRING", "DOUBLE", "INT", "DOUBLE", "INT", "INT", "INT", "DATETIME", "DATE"],
            "partition_cols": ["datetime", "symbol"], "sort_cols": ["symbol", "datetime"], "keep": "LAST",
        },
        "capital_flow": {
            "db": cfg.day_db, "table": cfg.capital_flow_table, "ensure_db": _ensure_day_db,
            "engine": "tsdb", "cols": CAPITAL_FLOW_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATE"],
            "partition_cols": ["trading_date"], "sort_cols": ["symbol", "trading_date"], "keep": "LAST",
        },
        "daily_snapshot": {
            "db": cfg.day_db, "table": cfg.daily_snapshot_table, "ensure_db": _ensure_day_db,
            "engine": "tsdb", "cols": SNAPSHOT_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "STRING", "INT", "INT", "INT", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DOUBLE", "DATE"],
            "partition_cols": ["trading_date"], "sort_cols": ["symbol", "trading_date"], "keep": "LAST",
        },
        "unusual_events": {
            "db": cfg.day_db, "table": cfg.unusual_table, "ensure_db": _ensure_day_db,
            "engine": "tsdb", "cols": UNUSUAL_COLUMNS,
            "types": ["SYMBOL", "INT", "SYMBOL", "STRING", "INT", "STRING", "DOUBLE", "STRING", "DATETIME", "DATE"],
            "partition_cols": ["trading_date"], "sort_cols": ["symbol", "datetime"], "keep": "ALL",
        },
        "finance_snapshot": {
            "db": cfg.meta_db, "table": cfg.finance_snapshot_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": FINANCE_SNAPSHOT_COLUMNS, "types": finance_types,
            "partition_col": "symbol",
        },
        "financial_reports": {
            "db": cfg.meta_db, "table": cfg.financial_reports_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": FINANCIAL_REPORT_COLUMNS,
            "types": ["SYMBOL", "INT", "SYMBOL", "DATE", "INT", "STRING"],
            "partition_col": "symbol",
        },
        "financial_files": {
            "db": cfg.meta_db, "table": cfg.financial_files_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": FINANCIAL_FILE_COLUMNS,
            "types": ["SYMBOL", "STRING", "LONG", "DATE", "INT", "DATETIME"],
            "partition_col": "filename",
        },
        "industry_history": {
            "db": cfg.meta_db, "table": cfg.industry_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": INDUSTRY_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "STRING", "STRING", "DATE"],
            "partition_col": "symbol",
        },
        "block_members": {
            "db": cfg.meta_db, "table": cfg.block_members_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": BLOCK_MEMBER_COLUMNS,
            "types": ["STRING", "INT", "SYMBOL", "SYMBOL", "DATE"],
            "partition_col": "symbol",
        },
        "boards": {
            "db": cfg.meta_db, "table": cfg.boards_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": BOARD_COLUMNS,
            "types": ["SYMBOL", "INT", "SYMBOL", "STRING", "STRING", "DOUBLE", "DOUBLE", "DOUBLE", "INT", "SYMBOL", "STRING", "DOUBLE", "DOUBLE", "DOUBLE", "DATE"],
            "partition_col": "symbol",
        },
        "index_members": {
            "db": cfg.meta_db, "table": cfg.index_members_table, "ensure_db": _ensure_meta_db,
            "engine": "olap", "cols": INDEX_MEMBER_COLUMNS,
            "types": ["SYMBOL", "SYMBOL", "SYMBOL", "SYMBOL", "STRING", "DOUBLE", "DOUBLE", "DATE"],
            "partition_col": "symbol",
        },
    }


def ensure_extra_table(
    session: Any,
    key: str,
    config: DdbConfig | None = None,
) -> tuple[str, str, bool]:
    """按注册表名确保扩展表存在，返回 ``(db_path, table_name, created)``。"""
    cfg = config or DdbConfig()
    specs = _extra_table_specs(cfg)
    if key not in specs:
        raise ValueError(f"未知扩展表 key={key!r}，可选: {', '.join(sorted(specs))}")
    spec = specs[key]
    spec["ensure_db"](session, cfg)
    if spec["engine"] == "olap":
        created = _ensure_olap_table(
            session, spec["db"], spec["table"], spec["cols"], spec["types"], spec["partition_col"]
        )
    else:
        created = _ensure_tsdb_table(
            session,
            spec["db"],
            spec["table"],
            spec["cols"],
            spec["types"],
            partition_cols=spec["partition_cols"],
            sort_cols=spec["sort_cols"],
            keep_duplicates=spec["keep"],
        )
    return spec["db"], spec["table"], created


def ensure_period_table(
    session: Any,
    period: str | KlinePeriod,
    config: DdbConfig | None = None,
) -> tuple[str, str, bool]:
    """确保指定周期的 DolphinDB 库和表存在，返回 ``(db_path, table_name, created)``。"""
    cfg = config or DdbConfig()
    table_name = normalize_period_name(period)
    if is_minute_period(table_name):
        created = _ensure_min_db_and_table(session, cfg, table_name)
        return cfg.min_db, table_name, created
    created = _ensure_day_db_and_table(session, cfg, table_name)
    return cfg.day_db, table_name, created


def ensure_universe_table(
    session: Any,
    config: DdbConfig | None = None,
) -> tuple[str, str, bool]:
    """确保 ``universe`` 库和表存在，返回 ``(db_path, table_name, created)``。"""
    cfg = config or DdbConfig()
    created = _ensure_meta_db_and_table(session, cfg)
    return cfg.meta_db, cfg.universe_table, created


def ensure_xdxr_table(
    session: Any,
    config: DdbConfig | None = None,
) -> tuple[str, str, bool]:
    """确保 ``xdxr`` 库和表存在，返回 ``(db_path, table_name, created)``。"""
    cfg = config or DdbConfig()
    created = _ensure_xdxr_db_and_table(session, cfg)
    return cfg.meta_db, cfg.xdxr_table, created


def create_tables(
    config: DdbConfig | None = None,
    *,
    session: Any | None = None,
    periods: Sequence[str | KlinePeriod] | None = None,
    include_universe: bool = True,
    include_xdxr: bool = True,
    include_futures: bool = False,
    include_extra: bool = False,
    drop_existing: bool = False,
) -> dict[str, bool]:
    """批量创建 ``universe``、``xdxr`` 及所有（或指定）K 线周期表与扩展表。

    参数:
        config: DolphinDB 配置（默认 ``192.168.50.11:8848``）。
        session: 可选外部已连接的 ``dolphindb.session``。
        periods: 要创建的周期列表；默认创建 ``KlinePeriod`` 全部 12 个周期表。
        include_universe: 是否同时创建代码表 ``universe``。
        include_xdxr: 是否同时创建除权除息表 ``xdxr``。
        include_futures: 是否同时创建衍生品 K 线表 ``fut_<period>``（含 settle/position）。
        include_extra: 是否同时创建扩展表（逐笔/竞价/分时/资金流/快照/财务/板块行业/异动/指数统计）。
        drop_existing: 是否先删除已有表再重建（谨慎使用）。

    返回:
        ``{db_table_key: created_bool}``，值为 ``True`` 表示本次新建，``False`` 表示已存在。
    """
    cfg = config or DdbConfig()
    target_periods = (
        [normalize_period_name(p) for p in periods]
        if periods is not None
        else [*DAILY_PLUS_PERIODS, *MINUTE_PERIODS]
    )

    results: dict[str, bool] = {}
    with ddb_session(cfg, session) as conn:
        if include_universe:
            if drop_existing and conn.existsTable(cfg.meta_db, cfg.universe_table):
                conn.run(
                    f"dropTable(database({_ddb_quote(cfg.meta_db)}), "
                    f"{_ddb_quote(cfg.universe_table)})"
                )
            db_path, tbl, created = ensure_universe_table(conn, cfg)
            results[f"{db_path}/{tbl}"] = created

        if include_xdxr:
            if drop_existing and conn.existsTable(cfg.meta_db, cfg.xdxr_table):
                conn.run(
                    f"dropTable(database({_ddb_quote(cfg.meta_db)}), "
                    f"{_ddb_quote(cfg.xdxr_table)})"
                )
            db_path, tbl, created = ensure_xdxr_table(conn, cfg)
            results[f"{db_path}/{tbl}"] = created

        for period_name in target_periods:
            db_path = cfg.db_for_period(period_name)
            if drop_existing and conn.existsTable(db_path, period_name):
                conn.run(
                    f"dropTable(database({_ddb_quote(db_path)}), "
                    f"{_ddb_quote(period_name)})"
                )
            db_path, tbl, created = ensure_period_table(conn, period_name, cfg)
            results[f"{db_path}/{tbl}"] = created

        if include_futures:
            for period_name in target_periods:
                db_path = cfg.db_for_period(period_name)
                ftbl = futures_table_name(period_name)
                if drop_existing and conn.existsTable(db_path, ftbl):
                    conn.run(
                        f"dropTable(database({_ddb_quote(db_path)}), {_ddb_quote(ftbl)})"
                    )
                db_path, tbl, created = ensure_futures_period_table(conn, period_name, cfg)
                results[f"{db_path}/{tbl}"] = created

        if include_extra:
            for key, spec in _extra_table_specs(cfg).items():
                if drop_existing and conn.existsTable(spec["db"], spec["table"]):
                    conn.run(
                        f"dropTable(database({_ddb_quote(spec['db'])}), "
                        f"{_ddb_quote(spec['table'])})"
                    )
                db_path, tbl, created = ensure_extra_table(conn, key, cfg)
                results[f"{db_path}/{tbl}"] = created

    return results


def drop_databases(
    config: DdbConfig | None = None,
    *,
    session: Any | None = None,
    include_meta: bool = True,
    include_day: bool = True,
    include_min: bool = True,
    include_tick: bool = True,
) -> list[str]:
    """删除本模块创建的 DFS 数据库（仅用于清理/重建）。"""
    cfg = config or DdbConfig()
    targets: list[str] = []
    if include_meta:
        targets.append(cfg.meta_db)
    if include_day:
        targets.append(cfg.day_db)
    if include_min:
        targets.append(cfg.min_db)
    if include_tick:
        targets.append(cfg.tick_db)

    dropped: list[str] = []
    with ddb_session(cfg, session) as conn:
        for db in targets:
            if conn.existsDatabase(db):
                conn.dropDatabase(db)
                dropped.append(db)
    return dropped


def list_period_tables() -> dict[str, tuple[str, KlinePeriod]]:
    """返回所有支持周期的 ``{period_name: (db_role, KlinePeriod)}`` 映射。"""
    return {
        name: ("min_db" if is_minute_period(name) else "day_db", period)
        for name, period in PERIOD_MAP.items()
    }
