"""DolphinDB 建库、建表与会话工具。"""
from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import dolphindb as ddb

from pytdxdata import KlinePeriod

from .config import (
    DAILY_PLUS_PERIODS,
    MINUTE_PERIODS,
    PERIOD_MAP,
    DdbConfig,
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


def _ensure_day_db_and_table(
    session: Any,
    cfg: DdbConfig,
    table_name: str,
) -> bool:
    """创建日线及以上周期表（RANGE 年分区 + TSDB 去重），返回是否新建了表。"""
    db_literal = _ddb_quote(cfg.day_db)
    tbl_literal = _ddb_quote(table_name)
    if not session.existsDatabase(cfg.day_db):
        session.run(
            f"""
            yearRange = date(1985.01M + 12*0..80)
            database({db_literal}, RANGE, yearRange, engine="TSDB")
            """
        )
    if session.existsTable(cfg.day_db, table_name):
        return False
    session.run(
        f"""
        db = database({db_literal})
        schema = table(
            1:0,
            `symbol`code`open`high`low`close`vol`amount`trading_date,
            [SYMBOL, SYMBOL, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DATE]
        )
        db.createPartitionedTable(
            table=schema,
            tableName={tbl_literal},
            partitionColumns="trading_date",
            sortColumns=`symbol`trading_date,
            keepDuplicates=LAST
        )
        """
    )
    return True


def _ensure_min_db_and_table(
    session: Any,
    cfg: DdbConfig,
    table_name: str,
) -> bool:
    """创建分钟周期表（按月 + 标的哈希复合分区 + TSDB 去重），返回是否新建了表。"""
    db_literal = _ddb_quote(cfg.min_db)
    tbl_literal = _ddb_quote(table_name)
    if not session.existsDatabase(cfg.min_db):
        session.run(
            f"""
            dbTime = database("", VALUE, 2005.01M..2050.01M)
            dbSym = database("", HASH, [SYMBOL, 20])
            database({db_literal}, COMPO, [dbTime, dbSym], engine="TSDB")
            """
        )
    if session.existsTable(cfg.min_db, table_name):
        return False
    session.run(
        f"""
        db = database({db_literal})
        schema = table(
            1:0,
            `symbol`code`open`high`low`close`vol`amount`datetime`trading_date,
            [SYMBOL, SYMBOL, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DOUBLE, DATETIME, DATE]
        )
        db.createPartitionedTable(
            table=schema,
            tableName={tbl_literal},
            partitionColumns=`datetime`symbol,
            sortColumns=`symbol`datetime,
            keepDuplicates=LAST
        )
        """
    )
    return True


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
    drop_existing: bool = False,
) -> dict[str, bool]:
    """批量创建 ``universe``、``xdxr`` 及所有（或指定）K 线周期表。

    参数:
        config: DolphinDB 配置（默认 ``192.168.50.11:8848``）。
        session: 可选外部已连接的 ``dolphindb.session``。
        periods: 要创建的周期列表；默认创建 ``KlinePeriod`` 全部 12 个周期表。
        include_universe: 是否同时创建代码表 ``universe``。
        include_xdxr: 是否同时创建除权除息表 ``xdxr``。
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

    return results


def drop_databases(
    config: DdbConfig | None = None,
    *,
    session: Any | None = None,
    include_meta: bool = True,
    include_day: bool = True,
    include_min: bool = True,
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
