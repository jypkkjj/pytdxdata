"""tdx_ddb 离线单元测试（覆盖建表、save_universe、分类、全量/增量 save_history_bar 与 CLI）。"""
from __future__ import annotations

import io
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Self

import pandas as pd
import pytest

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from pytdxdata import Adjust, KlinePeriod
from pytdxdata.models import SecurityBar, SecurityInfo, XdxrRecord
from tdx_ddb import (
    DAILY_PLUS_PERIODS,
    DAY_BAR_COLUMNS,
    MIN_BAR_COLUMNS,
    MINUTE_PERIODS,
    PERIOD_MAP,
    UNIVERSE_COLUMNS,
    XDXR_COLUMNS,
    DdbConfig,
    Scheduler,
    apply_xdxr_adjust,
    classify_universe,
    create_tables,
    format_duration,
    get_bars,
    get_universe,
    list_period_tables,
    load_universe,
    load_xdxr,
    save_history_bar,
    save_universe,
    save_xdxr,
    sync_after_close,
)
from tdx_ddb.__main__ import _build_parser
from tdx_ddb._progress import ProgressBar
from tdx_ddb.config import is_minute_period, parse_adjust, parse_period


class FakeDdbSession:
    """内存模拟 DolphinDB session，用于验证建表、删改查逻辑。"""

    def __init__(self) -> None:
        self.dbs: set[str] = set()
        self.tables: dict[tuple[str, str], pd.DataFrame] = {}
        self.scripts: list[str] = []
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def existsDatabase(self, db_path: str) -> bool:
        return db_path in self.dbs

    def existsTable(self, db_path: str, table_name: str) -> bool:
        return (db_path, table_name) in self.tables

    def dropDatabase(self, db_path: str) -> None:
        self.dbs.discard(db_path)
        for key in [k for k in self.tables if k[0] == db_path]:
            self.tables.pop(key, None)

    def run(self, script: str) -> Any:
        self.scripts.append(script)

        # dropTable(database("..."), "...")
        drop_m = re.search(
            r'dropTable\(database\("([^"]+)"\),\s*"([^"]+)"\)',
            script,
        )
        if drop_m:
            self.tables.pop((drop_m.group(1), drop_m.group(2)), None)
            return None

        # database("dfs://...", ...)
        db_m = re.search(r'database\("([^"]+)"', script)
        db_path = db_m.group(1) if db_m else ""
        if db_path and f'database("{db_path}",' in script:
            self.dbs.add(db_path)

        # db.createPartitionedTable(..., tableName="...", ...) or (schema, "universe", ...)
        if "createPartitionedTable" in script:
            tbl_m = re.search(r'tableName="([^"]+)"', script)
            if tbl_m:
                tbl = tbl_m.group(1)
            else:
                pos_m = re.search(r'createPartitionedTable\([^,]+,\s*"([^"]+)"', script)
                tbl = pos_m.group(1) if pos_m else ""
            if db_path and tbl:
                self.dbs.add(db_path)
                self.tables[(db_path, tbl)] = pd.DataFrame()
            return None

        # delete from pt [where ...]
        del_m = re.search(
            r'loadTable\("([^"]+)",\s*"([^"]+)"\);\s*delete from pt(?:\s+where (.+))?$',
            script.strip(),
        )
        if del_m:
            key = (del_m.group(1), del_m.group(2))
            df = self.tables.get(key, pd.DataFrame())
            where_part = del_m.group(3)
            if where_part is None:
                self.tables[key] = df.iloc[0:0].copy()
            elif not df.empty:
                matched = self._apply_where(df, where_part)
                self.tables[key] = df.drop(index=matched.index).reset_index(drop=True)
            return None

        # select max(col) as last_dt from loadTable("...", "...") group by symbol
        max_m = re.search(
            r'select max\((\w+)\) as last_dt from loadTable\("([^"]+)",\s*"([^"]+)"\) group by symbol',
            script,
        )
        if max_m:
            col, dbp, tbl = max_m.group(1), max_m.group(2), max_m.group(3)
            df = self.tables.get((dbp, tbl), pd.DataFrame())
            if df.empty:
                return pd.DataFrame({"symbol": pd.Series(dtype="object"), "last_dt": pd.Series(dtype="datetime64[ns]")})
            grp = df.groupby("symbol", as_index=False)[col].max().rename(columns={col: "last_dt"})
            return grp

        # select min(trading_date) as first_date from loadTable("...", "...") [where ...] group by symbol
        min_m = re.search(
            r'select min\((\w+)\) as first_date from loadTable\("([^"]+)",\s*"([^"]+)"\)(?:\s+where (.+?))?\s+group by symbol',
            script.strip(),
        )
        if min_m:
            col, dbp, tbl, where_part = min_m.group(1), min_m.group(2), min_m.group(3), min_m.group(4)
            df = self.tables.get((dbp, tbl), pd.DataFrame())
            if df.empty:
                return pd.DataFrame({"symbol": pd.Series(dtype="object"), "first_date": pd.Series(dtype="datetime64[ns]")})
            out = self._apply_where(df, where_part)
            if out.empty:
                return pd.DataFrame({"symbol": pd.Series(dtype="object"), "first_date": pd.Series(dtype="datetime64[ns]")})
            return out.groupby("symbol", as_index=False)[col].min().rename(columns={col: "first_date"})

        # select * or cols from loadTable("...", "...") [where ...] [context by ...] [order by ...] [limit N]
        sel_m = re.search(
            r'select (\*|[\w,\s]+) from loadTable\("([^"]+)",\s*"([^"]+)"\)(?:\s+where (.+?))?(?:\s+context by symbol csort (\w+) desc limit (\d+))?(?:\s+order by .+?)?(?:\s+limit (\d+))?$',
            script.strip(),
        )
        if sel_m:
            cols_part, dbp, tbl, where_part, csort_col, csort_limit, tail_limit = (
                sel_m.group(1).strip(),
                sel_m.group(2),
                sel_m.group(3),
                sel_m.group(4),
                sel_m.group(5),
                sel_m.group(6),
                sel_m.group(7),
            )
            df = self.tables.get((dbp, tbl), pd.DataFrame())
            if df.empty:
                return df.copy()
            out = self._apply_where(df, where_part)
            if cols_part != "*":
                want_cols = [c.strip() for c in cols_part.split(",")]
                out = out[want_cols].copy()
            if csort_col and csort_limit and not out.empty:
                lim = int(csort_limit)
                parts = [
                    grp.sort_values(csort_col, ascending=False).head(lim)
                    for _, grp in out.groupby("symbol", sort=False)
                ]
                out = pd.concat(parts, ignore_index=True) if parts else out.iloc[0:0].copy()
            elif tail_limit and not out.empty:
                out = out.head(int(tail_limit))
            return out.reset_index(drop=True)

        return None

    @staticmethod
    def _apply_where(df: pd.DataFrame, where_part: str | None) -> pd.DataFrame:
        out = df.copy()
        if not where_part:
            return out
        for clause in where_part.split(" and "):
            clause = clause.strip()
            in_m = re.match(r"(\w+)\s+in\s+\[([^\]]*)\]", clause)
            if in_m:
                col, raw_vals = in_m.group(1), in_m.group(2)
                strs = re.findall(r'"([^"]*)"', raw_vals)
                if strs:
                    out = out[out[col].isin(strs)]
                else:
                    nums = [int(x.strip()) for x in raw_vals.split(",") if x.strip()]
                    out = out[out[col].isin(nums)]
                continue
            cmp_m = re.match(
                r"(date|trading_date|report_date|datetime)\s*(>=|<=|=)\s*(\d{4}\.\d{2}\.\d{2}(?:T\d{2}:\d{2}:\d{2})?)",
                clause,
            )
            if cmp_m:
                col, op, val = cmp_m.group(1), cmp_m.group(2), cmp_m.group(3)
                ts = pd.Timestamp(val.replace(".", "-", 2).replace("T", " "))
                if op == ">=":
                    out = out[out[col] >= ts]
                elif op == "<=":
                    out = out[out[col] <= ts]
                else:
                    out = out[out[col] == ts]
                continue
            eq_str_m = re.match(r'(\w+)\s*=\s*"([^"]*)"', clause)
            if eq_str_m:
                col, val = eq_str_m.group(1), eq_str_m.group(2)
                out = out[out[col] == val]
                continue
            eq_int_m = re.match(r"(\w+)\s*=\s*(-?\d+)", clause)
            if eq_int_m:
                col, val = eq_int_m.group(1), int(eq_int_m.group(2))
                out = out[out[col] == val]
                continue
        return out


@pytest.fixture
def fake_ddb(monkeypatch: pytest.MonkeyPatch) -> FakeDdbSession:
    """替换 dolphindb.TableAppender 与 connect_ddb 为内存模拟实现。"""
    sess = FakeDdbSession()

    class _FakeAppender:
        def __init__(self, *, db_path: str, table_name: str, conn: FakeDdbSession, action: str = "") -> None:
            self.key = (db_path, table_name)
            self.conn = conn
            self.action = action

        def append(self, df: pd.DataFrame) -> None:
            old = self.conn.tables.get(self.key, pd.DataFrame())
            merged = df.copy() if old.empty else pd.concat([old, df], ignore_index=True)
            # 模拟 TSDB keepDuplicates=LAST 去重
            if self.key[1] in MINUTE_PERIODS and not merged.empty:
                merged = merged.drop_duplicates(subset=["symbol", "datetime"], keep="last").reset_index(drop=True)
            elif self.key[1] in DAILY_PLUS_PERIODS and not merged.empty:
                merged = merged.drop_duplicates(subset=["symbol", "trading_date"], keep="last").reset_index(drop=True)
            self.conn.tables[self.key] = merged

    monkeypatch.setattr("tdx_ddb._helpers.ddb.TableAppender", _FakeAppender)
    monkeypatch.setattr("tdx_ddb.schema.connect_ddb", lambda config=None: sess)
    return sess


class FakeTdxClient:
    """模拟 TdxData 异步接口，支持 list 返回与调用日志记录。"""

    def __init__(
        self,
        universe_by_market: dict[str, list[SecurityInfo]] | None = None,
        bars_map: dict[tuple[str, int], list[SecurityBar]] | None = None,
        xdxr_map: dict[str, list[XdxrRecord]] | None = None,
        fail_symbols: set[str] | None = None,
        as_dataframe: bool = False,
    ) -> None:
        self.universe_by_market = universe_by_market or {}
        self.bars_map = bars_map or {}
        self.xdxr_map = xdxr_map or {}
        self.fail_symbols = fail_symbols or set()
        self.as_dataframe = as_dataframe
        self.universe_calls: list[tuple[str | None, bool]] = []
        self.bar_calls: list[dict[str, Any]] = []
        self.xdxr_calls: list[list[str]] = []

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def get_universe(self, market: str | None = None, *, full_names: bool = True) -> Any:
        self.universe_calls.append((market, full_names))
        if market == "all":
            rows = [r for vals in self.universe_by_market.values() for r in vals]
        else:
            rows = list(self.universe_by_market.get(str(market), []))
        if not self.as_dataframe:
            return rows
        return pd.DataFrame(
            [
                {
                    "market": r.market,
                    "code": r.code,
                    "name": r.name,
                    "volunit": r.volunit,
                    "decimal_point": r.decimal_point,
                    "pre_close": r.pre_close,
                    "symbol": r.symbol,
                    "kind": r.kind,
                }
                for r in rows
            ]
        )

    async def get_bars(
        self,
        symbols: str | list[str],
        period: KlinePeriod = KlinePeriod.DAY,
        *,
        start: int = 0,
        count: int = 800,
        adjust: Adjust | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        concurrency: int = 6,
        pipeline: int | None = None,
    ) -> Any:
        syms = [symbols] if isinstance(symbols, str) else list(symbols)
        self.bar_calls.append(
            {
                "symbols": syms,
                "period": period,
                "count": count,
                "adjust": adjust,
                "start_date": start_date,
                "end_date": end_date,
                "pipeline": pipeline,
            }
        )
        out: list[SecurityBar] = []
        for s in syms:
            if s in self.fail_symbols:
                raise RuntimeError(f"mock failure for {s}")
            rows = list(self.bars_map.get((s, int(period)), []))
            if start_date is not None:
                rows = [b for b in rows if b.datetime >= start_date]
            if end_date is not None:
                rows = [b for b in rows if b.datetime <= end_date]
            out.extend(rows)
        if not self.as_dataframe:
            return out
        return pd.DataFrame(
            [
                {
                    "market": b.market,
                    "code": b.code,
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "vol": b.vol,
                    "amount": b.amount,
                    "datetime": b.datetime,
                    "trading_date": b.trading_date,
                    "symbol": b.symbol,
                }
                for b in out
            ]
        )

    async def get_xdxr(self, symbols: str | list[str]) -> Any:
        syms = [symbols] if isinstance(symbols, str) else list(symbols)
        self.xdxr_calls.append(syms)
        out: list[XdxrRecord] = []
        for s in syms:
            if s in self.fail_symbols:
                raise RuntimeError(f"mock xdxr failure for {s}")
            out.extend(self.xdxr_map.get(s, []))
        if not self.as_dataframe:
            return out
        return pd.DataFrame(
            [
                {
                    "market": r.market,
                    "code": r.code,
                    "date": pd.Timestamp(r.date),
                    "category": r.category,
                    "name": r.name,
                    "fenhong": r.fenhong,
                    "peigujia": r.peigujia,
                    "songzhuangu": r.songzhuangu,
                    "peigu": r.peigu,
                    "suogu": r.suogu,
                    "xingquanjia": r.xingquanjia,
                    "fenshu": r.fenshu,
                    "panqian_liutong": r.panqian_liutong,
                    "qian_zongguben": r.qian_zongguben,
                    "panhou_liutong": r.panhou_liutong,
                    "hou_zongguben": r.hou_zongguben,
                    "symbol": r.symbol,
                }
                for r in out
            ]
        )


def _sample_universe() -> dict[str, list[SecurityInfo]]:
    return {
        "sh": [
            SecurityInfo(1, "600000", "浦发银行", 100, 2, 10.2, "sh600000", ""),
            SecurityInfo(1, "000001", "上证指数", 100, 2, 3200.0, "sh000001", ""),
            SecurityInfo(1, "510010", "治理ETF", 100, 3, 1.75, "sh510010", ""),
            SecurityInfo(1, "880823", "自定义指数", 100, 2, 1000.0, "sh880823", ""),
        ],
        "sz": [
            SecurityInfo(0, "000001", "平安银行", 100, 2, 11.5, "sz000001", ""),
            SecurityInfo(0, "399001", "深证成指", 100, 2, 10200.0, "sz399001", ""),
            SecurityInfo(0, "159585", "软件ETF富国", 100, 3, 1.12, "sz159585", ""),
        ],
        "hk": [
            SecurityInfo(31, "00700", "腾讯控股", 0, 2, 0.0, "hk00700", "港股主板"),
        ],
    }


def _bar(
    market: int,
    code: str,
    symbol: str,
    dt: datetime,
    close: float = 10.0,
) -> SecurityBar:
    return SecurityBar(
        market=market,
        code=code,
        open=close - 0.1,
        high=close + 0.2,
        low=close - 0.2,
        close=close,
        vol=1000.0,
        amount=10000.0,
        year=dt.year,
        month=dt.month,
        day=dt.day,
        hour=dt.hour,
        minute=dt.minute,
        symbol=symbol,
    )


def test_config_periods_and_adjust():
    assert len(PERIOD_MAP) == len(list(KlinePeriod))
    assert set(MINUTE_PERIODS) | set(DAILY_PLUS_PERIODS) == set(PERIOD_MAP.keys())
    assert parse_period("MIN_1") == ("min_1", KlinePeriod.MIN_1)
    assert parse_period(KlinePeriod.YEAR_ALT) == ("year_alt", KlinePeriod.YEAR_ALT)
    assert is_minute_period("min_1") is True
    assert is_minute_period("min_3") is True
    assert is_minute_period("day") is False
    assert parse_adjust("hfq") == Adjust.HFQ
    assert parse_adjust(None) == Adjust.NONE
    with pytest.raises(ValueError, match="不支持的 K 线周期"):
        parse_period("bad_period")
    with pytest.raises(ValueError, match="不支持的复权方式"):
        parse_adjust("bad_adj")


def test_create_tables_idempotent(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    first = create_tables(cfg, session=fake_ddb)
    assert first[f"{cfg.meta_db}/{cfg.universe_table}"] is True
    assert first[f"{cfg.meta_db}/{cfg.xdxr_table}"] is True
    assert all(first[f"{cfg.day_db}/{p}"] is True for p in DAILY_PLUS_PERIODS)
    assert all(first[f"{cfg.min_db}/{p}"] is True for p in MINUTE_PERIODS)
    assert len(list_period_tables()) == 12

    # 幂等再次调用返回 False
    second = create_tables(cfg, session=fake_ddb)
    assert all(v is False for v in second.values())

    # drop_existing 重建
    rebuilt = create_tables(
        cfg,
        periods=["day"],
        include_universe=False,
        include_xdxr=False,
        drop_existing=True,
        session=fake_ddb,
    )
    assert rebuilt == {f"{cfg.day_db}/day": True}


def test_save_universe_replaces_only_target_market(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    td = FakeTdxClient(_sample_universe())

    # 首次写入 sh + sz
    res1 = save_universe(["sh", "sz"], config=cfg, td=td, session=fake_ddb)
    assert res1.rows == 7
    df1 = load_universe(config=cfg, session=fake_ddb)
    assert list(df1.columns) == list(UNIVERSE_COLUMNS)
    assert set(df1["market"]) == {"sh", "sz"}
    assert df1.loc[df1["symbol"] == "sz159585", "name"].iloc[0] == "软件ETF富国"

    # 单独刷新 sh：保留 sz，替换 sh
    updated_uni = _sample_universe()
    updated_uni["sh"] = [SecurityInfo(1, "600036", "招商银行", 100, 2, 35.0, "sh600036", "")]
    td2 = FakeTdxClient(updated_uni)
    res2 = save_universe(["sh"], config=cfg, td=td2, session=fake_ddb)
    assert res2.deleted_markets == ["sh"]
    assert res2.rows == 1

    df2 = load_universe(config=cfg, session=fake_ddb)
    assert set(df2[df2["market"] == "sh"]["symbol"]) == {"sh600036"}
    assert set(df2[df2["market"] == "sz"]["symbol"]) == {"sz000001", "sz399001", "sz159585"}


def test_save_universe_supports_ex_and_dataframe_backend(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    td = FakeTdxClient(_sample_universe(), as_dataframe=True)
    res = save_universe(["sh", "hk"], config=cfg, td=td, session=fake_ddb)
    assert res.rows == 5
    df = load_universe(["hk"], config=cfg, session=fake_ddb)
    assert df["market"].tolist() == ["hk"]
    assert df["symbol"].tolist() == ["hk00700"]


def test_save_universe_keeps_old_data_if_fetch_fails(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    td_ok = FakeTdxClient(_sample_universe())
    save_universe(["sh"], config=cfg, td=td_ok, session=fake_ddb)

    class BrokenTdx(FakeTdxClient):
        async def get_universe(self, market: str | None = None, *, full_names: bool = True):
            raise ConnectionError("network down")

    with pytest.raises(ConnectionError):
        save_universe(["sh"], config=cfg, td=BrokenTdx(), session=fake_ddb)

    df = load_universe(["sh"], config=cfg, session=fake_ddb)
    assert len(df) == 4


def test_classify_universe(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    td = FakeTdxClient(_sample_universe())
    save_universe(["sh", "sz", "hk"], config=cfg, td=td, session=fake_ddb)
    df = load_universe(["sh", "sz"], config=cfg, session=fake_ddb)
    groups = classify_universe(df, other_codes=["880823", "bj920992"])

    assert groups["stock"] == ["sh600000", "sz000001"]
    assert groups["index"] == ["sh000001", "sh880823", "sz399001"]
    assert groups["etf"] == ["sh510010", "sz159585"]
    assert groups["other"] == ["880823", "bj920992"]
    assert len(groups["all"]) == 9


def test_get_universe_filters_and_validation(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()

    # 表未建立时返回空标准列 DataFrame
    df_missing = get_universe(config=cfg, session=fake_ddb)
    assert df_missing.empty
    assert list(df_missing.columns) == list(UNIVERSE_COLUMNS)

    td = FakeTdxClient(_sample_universe())
    save_universe(["sh", "sz", "hk"], config=cfg, td=td, session=fake_ddb)

    # 全量 / all 读取
    df_all = get_universe(config=cfg, session=fake_ddb)
    assert len(df_all) == 8
    assert df_all["symbol"].equals(get_universe("all", config=cfg, session=fake_ddb)["symbol"])

    # 按市场过滤
    df_sh = get_universe("sh", config=cfg, session=fake_ddb)
    assert set(df_sh["market"]) == {"sh"}
    assert len(df_sh) == 4

    # 按 data_types 过滤（支持单值、组合与 all）
    df_stock_etf = get_universe(["sh", "sz"], data_types=["stock", "etf"], config=cfg, session=fake_ddb)
    assert df_stock_etf["symbol"].tolist() == ["sh600000", "sh510010", "sz000001", "sz159585"]
    df_idx = get_universe(data_types="index", config=cfg, session=fake_ddb)
    assert df_idx["symbol"].tolist() == ["sh000001", "sh880823", "sz399001"]
    assert len(get_universe(["sh", "sz"], data_types="all", config=cfg, session=fake_ddb)) == 7

    # market 直接传 stock / index / etf，以及与市场前缀混传
    assert get_universe("stock", config=cfg, session=fake_ddb)["symbol"].tolist() == [
        "sh600000",
        "sz000001",
    ]
    assert get_universe("index", config=cfg, session=fake_ddb)["symbol"].tolist() == [
        "sh000001",
        "sh880823",
        "sz399001",
    ]
    assert get_universe("etf", config=cfg, session=fake_ddb)["symbol"].tolist() == [
        "sh510010",
        "sz159585",
    ]
    assert get_universe(["stock", "etf"], config=cfg, session=fake_ddb)["symbol"].tolist() == [
        "sh600000",
        "sh510010",
        "sz000001",
        "sz159585",
    ]
    assert get_universe(["sh", "etf"], config=cfg, session=fake_ddb)["symbol"].tolist() == ["sh510010"]
    assert get_universe(["all", "etf"], config=cfg, session=fake_ddb)["symbol"].tolist() == [
        "sh510010",
        "sz159585",
    ]
    assert get_universe("stock", data_types="etf", config=cfg, session=fake_ddb).empty

    # 按 symbols 与组合条件过滤
    df_sym = get_universe(symbols=["sz000001", "hk00700"], config=cfg, session=fake_ddb)
    assert set(df_sym["symbol"]) == {"sz000001", "hk00700"}
    assert get_universe(symbols="sz000001", data_types="index", config=cfg, session=fake_ddb).empty

    # 非法参数校验
    with pytest.raises(ValueError, match="未知市场"):
        get_universe("foo", config=cfg, session=fake_ddb)
    with pytest.raises(ValueError, match="market 不能为空"):
        get_universe([], config=cfg, session=fake_ddb)
    with pytest.raises(ValueError, match="data_types"):
        get_universe(data_types="other", config=cfg, session=fake_ddb)
    with pytest.raises(ValueError, match="data_types"):
        get_universe(data_types=[], config=cfg, session=fake_ddb)
    with pytest.raises(ValueError, match="无法识别标的"):
        get_universe(symbols="xx999", config=cfg, session=fake_ddb)


def _dt(text: str) -> datetime:
    return pd.Timestamp(text).to_pydatetime()


def test_save_history_bar_other_and_incremental(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    bars = {
        ("880823", int(KlinePeriod.DAY)): [
            _bar(1, "880823", "880823", _dt("2026-12-03 15:00:00"), 1000.0),
            _bar(1, "880823", "880823", _dt("2026-12-04 15:00:00"), 1010.0),
        ],
        ("880823", int(KlinePeriod.MIN_1)): [
            _bar(1, "880823", "880823", _dt("2026-12-04 14:59:00"), 1009.0),
            _bar(1, "880823", "880823", _dt("2026-12-04 15:00:00"), 1010.0),
        ],
    }
    td = FakeTdxClient(bars_map=bars)

    # 1) 仅 other：不触发 get_universe，新标的自动走全量(pipeline=1)
    stats1 = save_history_bar(["other"], ["day", "min_1"], config=cfg, td=td, session=fake_ddb)
    assert td.universe_calls == []
    assert stats1["day"].full_symbols == 1
    assert stats1["day"].rows_written == 2
    assert stats1["min_1"].rows_written == 2

    day_df = fake_ddb.tables[(cfg.day_db, "day")]
    min_df = fake_ddb.tables[(cfg.min_db, "min_1")]
    assert tuple(day_df.columns) == DAY_BAR_COLUMNS
    assert tuple(min_df.columns) == MIN_BAR_COLUMNS

    # 2) 第二次增量：已有数据 -> 使用数据库中 max 时间作为 start_date，且 TSDB 去重修正旧收盘价
    bars[("880823", int(KlinePeriod.DAY))][1] = _bar(
        1, "880823", "880823", _dt("2026-12-04 15:00:00"), 1012.5
    )
    bars[("880823", int(KlinePeriod.DAY))].append(
        _bar(1, "880823", "880823", _dt("2026-12-05 15:00:00"), 1020.0)
    )
    bars[("880823", int(KlinePeriod.MIN_1))].append(
        _bar(1, "880823", "880823", _dt("2026-12-05 09:31:00"), 1015.0)
    )

    stats2 = save_history_bar(["other"], ["day", "min_1"], config=cfg, td=td, session=fake_ddb)
    assert stats2["day"].incremental_symbols == 1
    assert stats2["day"].full_symbols == 0
    assert stats2["day"].rows_written == 2  # 12-04 修正 + 12-05 新增
    day_df2 = fake_ddb.tables[(cfg.day_db, "day")]
    assert len(day_df2) == 3
    assert day_df2.loc[day_df2["trading_date"] == pd.Timestamp("2026-12-04"), "close"].iloc[0] == 1012.5
    min_df2 = fake_ddb.tables[(cfg.min_db, "min_1")]
    assert len(min_df2) == 3


def test_save_history_bar_bulk_incremental_and_failure_isolation(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    uni = {
        "sh": [
            SecurityInfo(1, f"6000{i:02d}", f"股票{i}", 100, 2, 10.0, f"sh6000{i:02d}", "")
            for i in range(20)
        ],
        "sz": [],
    }
    bars: dict[tuple[str, int], list[SecurityBar]] = {}
    for i in range(20):
        sym = f"sh6000{i:02d}"
        bars[(sym, int(KlinePeriod.DAY))] = [
            _bar(1, f"6000{i:02d}", sym, _dt("2026-12-03 15:00:00"), 10.0),
            _bar(1, f"6000{i:02d}", sym, _dt("2026-12-04 15:00:00"), 10.5),
        ]

    # 先写全量，其中 sh600019 失败不影响其余 19 只落盘
    td_fail = FakeTdxClient(uni, bars_map=bars, fail_symbols={"sh600019"})
    res_full = save_history_bar(
        ["stock"],
        ["day"],
        mode="all",
        config=cfg,
        td=td_fail,
        session=fake_ddb,
        batch_size=10,
    )
    assert res_full["day"].target_symbols == 20
    assert len(res_full["day"].failed_symbols) == 1
    assert "sh600019" in res_full["day"].failed_symbols
    assert len(fake_ddb.tables[(cfg.day_db, "day")]) == 38  # 19 * 2

    # 下一日增量：19 只走 bulk start_date（单次调用 19 只>=16），sh600019 自动作为新标的补齐
    for i in range(20):
        sym = f"sh6000{i:02d}"
        bars[(sym, int(KlinePeriod.DAY))].append(
            _bar(1, f"6000{i:02d}", sym, _dt("2026-12-05 15:00:00"), 11.0)
        )
    td_ok = FakeTdxClient(uni, bars_map=bars)
    res_inc = save_history_bar(
        ["stock"],
        ["day"],
        mode="incremental",
        config=cfg,
        td=td_ok,
        session=fake_ddb,
        batch_size=50,
    )
    assert res_inc["day"].incremental_symbols == 19
    assert res_inc["day"].full_symbols == 1
    assert any(len(c["symbols"]) == 19 and c["start_date"] == _dt("2026-12-04") for c in td_ok.bar_calls)
    assert len(fake_ddb.tables[(cfg.day_db, "day")]) == 60  # 20 * 3


async def test_sync_wrapper_inside_running_event_loop(fake_ddb: FakeDdbSession, monkeypatch: pytest.MonkeyPatch):
    """验证 Jupyter/已存在运行中事件循环时，不传外部 td 调用 save_universe 仍可正常返回。"""
    cfg = DdbConfig()
    fake_td = FakeTdxClient(_sample_universe())
    monkeypatch.setattr("tdx_ddb._helpers.TdxData", lambda **kwargs: fake_td)

    res = save_universe(["sh"], config=cfg, session=fake_ddb)
    assert res.rows == 4


def test_cli_parser_accepts_expected_subcommands():
    parser = _build_parser()
    args_init = parser.parse_args(["init", "--periods", "day", "min_1"])
    assert args_init.command == "init"
    assert args_init.periods == ["day", "min_1"]

    args_uni = parser.parse_args(["universe", "--markets", "sh", "sz"])
    assert args_uni.command == "universe"
    assert args_uni.markets == ["sh", "sz"]

    args_bars = parser.parse_args(
        ["bars", "--types", "index", "other", "--periods", "day", "min_1", "--mode", "all"]
    )
    assert args_bars.command == "bars"
    assert args_bars.types == ["index", "other"]
    assert args_bars.periods == ["day", "min_1"]
    assert args_bars.mode == "all"


def test_is_cn_index_covers_sh999_and_sz395():
    from pytdxdata.symbols import is_cn_index

    assert is_cn_index(1, "999999") is True
    assert is_cn_index(1, "000001") is True
    assert is_cn_index(1, "880823") is True
    assert is_cn_index(0, "395001") is True
    assert is_cn_index(0, "399001") is True
    assert is_cn_index(0, "000001") is False


def test_progress_bar_and_duration_formatting():
    assert format_duration(8.4) == "8.40s"
    assert format_duration(78.4) == "1m 18.4s"
    assert format_duration(3725) == "1h 02m 05s"

    buf = io.StringIO()
    pbar = ProgressBar("day", 10, enabled=True, unit="行", stream=buf)
    pbar.advance(5, rows=500)
    elapsed = pbar.finish()
    text = buf.getvalue()
    assert elapsed >= 0.0
    assert "[day]" in text
    assert "10/10 (100.0%)" in text
    assert "+500行" in text
    assert "已用" in text


def test_cli_no_progress_and_stats_elapsed(fake_ddb: FakeDdbSession, capsys: pytest.CaptureFixture[str]):
    parser = _build_parser()
    args = parser.parse_args(["--no-progress", "bars", "--types", "other", "--periods", "day"])
    assert args.no_progress is True

    cfg = DdbConfig()
    bars = {
        ("880823", int(KlinePeriod.DAY)): [
            _bar(1, "880823", "880823", _dt("2026-12-04 15:00:00"), 5878.65),
        ]
    }
    td = FakeTdxClient(bars_map=bars)
    res = save_history_bar(
        ["other"],
        ["day"],
        config=cfg,
        td=td,
        session=fake_ddb,
        show_progress=True,
    )
    assert res["day"].elapsed_seconds >= 0.0
    err = capsys.readouterr().err
    assert "[day]" in err
    assert "总下载时长:" in err


def test_save_xdxr_same_day_categories_failure_isolation_and_load(fake_ddb: FakeDdbSession):
    """验证 xdxr 宽表保存、同日多类别并存、单标失败不删旧数据、load_xdxr 过滤及 EX 拒绝。"""
    cfg = DdbConfig()
    xdxr_data = {
        "sz000001": [
            XdxrRecord(
                0, "000001", 2026, 6, 15, 1, "除权除息",
                fenhong=0.25, songzhuangu=0.2, symbol="sz000001",
            ),
            # 同一天第二条不同 category 记录（送配股上市/股本变化），不能被覆盖丢弃
            XdxrRecord(
                0, "000001", 2026, 6, 15, 2, "送配股上市",
                panqian_liutong=1000.0, panhou_liutong=1200.0, symbol="sz000001",
            ),
            # 无效日期占位应跳过
            XdxrRecord(0, "000001", 0, 0, 0, 1, "除权除息", symbol="sz000001"),
        ],
        "sh510010": [
            XdxrRecord(1, "510010", 2009, 12, 8, 11, "扩缩股", suogu=1.113, symbol="sh510010"),
        ],
        "sh600000": [
            XdxrRecord(1, "600000", 2026, 7, 16, 1, "除权除息", fenhong=0.42, symbol="sh600000"),
        ],
    }
    td_ok = FakeTdxClient(_sample_universe(), xdxr_map=xdxr_data)
    st1 = save_xdxr(config=cfg, td=td_ok, session=fake_ddb)
    assert st1.created_table is True
    assert st1.target_symbols == 4  # stock (sh600000, sz000001) + etf (sh510010, sz159585)
    assert st1.succeeded_symbols == 4
    assert st1.rows_written == 4  # sz000001*2 + sh510010*1 + sh600000*1

    df_all = load_xdxr(config=cfg, session=fake_ddb)
    assert tuple(df_all.columns) == XDXR_COLUMNS
    assert len(df_all[df_all["symbol"] == "sz000001"]) == 2

    df_cat1 = load_xdxr("sz000001", category=1, start_date="2026-01-01", config=cfg, session=fake_ddb)
    assert len(df_cat1) == 1
    assert df_cat1["fenhong"].iloc[0] == 0.25

    # 单只失败：sz000001 失败时不删其已有数据；sh600000 成功更新
    xdxr_data["sh600000"].append(
        XdxrRecord(1, "600000", 2026, 11, 1, 5, "股本变化", hou_zongguben=293521.0, symbol="sh600000")
    )
    td_fail = FakeTdxClient(_sample_universe(), xdxr_map=xdxr_data, fail_symbols={"sz000001"})
    st2 = save_xdxr(symbols=["sz000001", "sh600000"], config=cfg, td=td_fail, session=fake_ddb)
    assert st2.succeeded_symbols == 1
    assert "sz000001" in st2.failed_symbols
    assert len(load_xdxr("sz000001", config=cfg, session=fake_ddb)) == 2
    assert len(load_xdxr("sh600000", config=cfg, session=fake_ddb)) == 2

    # 扩展市场拒绝
    with pytest.raises(ValueError, match="仅支持 A 股标的"):
        save_xdxr(symbols=["hk00700"], config=cfg, td=td_ok, session=fake_ddb)

    # CLI xdxr 参数解析
    parser = _build_parser()
    args_xdxr = parser.parse_args(["xdxr", "--symbols", "sz000001", "sh600000"])
    assert args_xdxr.command == "xdxr"
    assert args_xdxr.symbols == ["sz000001", "sh600000"]


def test_save_history_bar_skips_zero_date_sentinel_bars(fake_ddb: FakeDdbSession):
    """通达信部分板块指数(如 880823)历史最老一条带 year=0/month=0/day=0，应安全跳过而不报错。"""
    cfg = DdbConfig()
    sentinel = SecurityBar(
        market=1,
        code="880823",
        open=0.0,
        high=0.0,
        low=0.0,
        close=0.0,
        vol=0.0,
        amount=0.0,
        year=0,
        month=0,
        day=0,
        hour=15,
        minute=0,
        symbol="880823",
    )
    bars = {
        ("880823", int(KlinePeriod.DAY)): [
            sentinel,
            _bar(1, "880823", "880823", _dt("2026-12-04 15:00:00"), 5878.65),
        ],
        ("880823", int(KlinePeriod.MIN_1)): [
            sentinel,
            _bar(1, "880823", "880823", _dt("2026-12-04 15:00:00"), 5878.65),
        ],
    }
    td = FakeTdxClient(bars_map=bars)
    stats = save_history_bar(["other"], ["day", "min_1"], config=cfg, td=td, session=fake_ddb)
    assert stats["day"].rows_written == 1
    assert stats["day"].failed_symbols == {}
    assert stats["min_1"].rows_written == 1
    assert stats["min_1"].failed_symbols == {}


def test_save_history_bar_defaults_to_no_disk_cache(fake_ddb: FakeDdbSession, monkeypatch: pytest.MonkeyPatch):
    """save_history_bar 默认不读取 ./tdx_cache 磁盘缓存，防止残缺缓存阻断全量回补。"""
    seen_cache_dirs: list[object] = []

    class _RecordingTdx(FakeTdxClient):
        def __init__(self, **kwargs: Any) -> None:
            seen_cache_dirs.append(kwargs.get("cache_dir"))
            super().__init__(bars_map={("880823", int(KlinePeriod.DAY)): []})

    monkeypatch.setattr("tdx_ddb._helpers.TdxData", _RecordingTdx)
    cfg = DdbConfig(cache_dir="./tdx_cache")
    save_history_bar(["other"], ["day"], config=cfg, session=fake_ddb)
    assert seen_cache_dirs == [None]


def test_get_bars_tdx_qfq_hfq_suogu_and_windowing(fake_ddb: FakeDdbSession):
    """验证 DolphinDB get_bars 在精确复权、扩缩股(cat=11)、cat=12 忽略及窗口切片下表现正确。"""
    cfg = DdbConfig()
    bars = {
        ("sz000001", int(KlinePeriod.DAY)): [
            _bar(0, "000001", "sz000001", _dt("2025-06-11 15:00:00"), 11.85),
            _bar(0, "000001", "sz000001", _dt("2025-06-12 15:00:00"), 11.68),
            _bar(0, "000001", "sz000001", _dt("2026-06-11 15:00:00"), 11.30),
            _bar(0, "000001", "sz000001", _dt("2026-06-12 15:00:00"), 11.24),
        ],
        ("sh510010", int(KlinePeriod.DAY)): [
            _bar(1, "510010", "sh510010", _dt("2013-12-19 15:00:00"), 0.513),
            _bar(1, "510010", "sh510010", _dt("2013-12-23 15:00:00"), 1.980),
        ],
        ("sz000001", int(KlinePeriod.MIN_1)): [
            _bar(0, "000001", "sz000001", _dt("2026-06-11 14:59:00"), 11.28),
            _bar(0, "000001", "sz000001", _dt("2026-06-11 15:00:00"), 11.30),
            _bar(0, "000001", "sz000001", _dt("2026-06-12 09:31:00"), 11.20),
        ],
    }
    xdxr = {
        "sz000001": [
            # 早于首根日线 2025-06-11 的上市前事件，HFQ 必须跳过
            XdxrRecord(0, "000001", 2024, 1, 10, 1, "除权除息", fenhong=0.50, symbol="sz000001"),
            XdxrRecord(0, "000001", 2025, 6, 12, 1, "除权除息", fenhong=0.362, symbol="sz000001"),
            # 非流通股缩股 category=12 不应改变价格
            XdxrRecord(0, "000001", 2026, 2, 1, 12, "非流通股缩股", suogu=0.65, symbol="sz000001"),
            XdxrRecord(0, "000001", 2026, 6, 12, 1, "除权除息", fenhong=0.360, symbol="sz000001"),
        ],
        "sh510010": [
            # 4 缩 1 缩股事件，QFQ 除以 0.25，HFQ 乘以 0.25
            XdxrRecord(1, "510010", 2013, 12, 23, 11, "扩缩股", suogu=0.25, symbol="sh510010"),
        ],
    }
    td = FakeTdxClient(_sample_universe(), bars_map=bars, xdxr_map=xdxr)
    save_history_bar(["stock", "etf"], ["day", "min_1"], mode="all", config=cfg, td=td, session=fake_ddb)
    save_xdxr(["stock", "etf"], config=cfg, td=td, session=fake_ddb)

    # 1) 不复权 vs 前复权 vs 后复权 (sz000001)
    df_none = get_bars("sz000001", "day", adjust=Adjust.NONE, config=cfg, session=fake_ddb)
    assert list(df_none["close"]) == pytest.approx([11.85, 11.68, 11.30, 11.24])

    df_qfq = get_bars("sz000001", "day", adjust="qfq", round_digits=3, config=cfg, session=fake_ddb)
    # 2025-06-11 受 2025-06-12 (-0.362) 和 2026-06-12 (-0.360) 两次分红前复权
    assert list(df_qfq["close"]) == pytest.approx([11.128, 11.320, 10.940, 11.240])
    # 成交量保持原值
    assert list(df_qfq["vol"]) == list(df_none["vol"])

    df_hfq = get_bars("sz000001", "day", adjust="hfq", round_digits=3, config=cfg, session=fake_ddb)
    # 2025-06-11 不受 2024-01-10 上市前事件影响；之后累加分红
    assert list(df_hfq["close"]) == pytest.approx([11.850, 12.042, 11.662, 11.962])

    # 2) 按日期区间截取时，HFQ 仍按日线首日(2025-06-11)锚定，与全量口径一致
    df_hfq_slice = get_bars(
        "sz000001",
        "day",
        adjust="hfq",
        start_date="2026-06-11",
        end_date="2026-06-12",
        round_digits=3,
        config=cfg,
        session=fake_ddb,
    )
    assert list(df_hfq_slice["close"]) == pytest.approx([11.662, 11.962])

    # 3) 分钟线按 trading_date 与 xdxr 对齐，且 HFQ 同样锚定日线首日
    df_m1_qfq = get_bars("sz000001", KlinePeriod.MIN_1, adjust="qfq", round_digits=3, config=cfg, session=fake_ddb)
    assert list(df_m1_qfq["close"]) == pytest.approx([10.920, 10.940, 11.200])
    df_m1_hfq = get_bars("sz000001", KlinePeriod.MIN_1, adjust="hfq", round_digits=3, config=cfg, session=fake_ddb)
    assert list(df_m1_hfq["close"]) == pytest.approx([11.642, 11.662, 11.922])

    # 4) 扩缩股 category=11 验证
    df_510_qfq = get_bars("sh510010", "day", adjust="qfq", round_digits=3, config=cfg, session=fake_ddb)
    assert list(df_510_qfq["close"]) == pytest.approx([2.052, 1.980])
    df_510_hfq = get_bars("sh510010", "day", adjust="hfq", round_digits=3, config=cfg, session=fake_ddb)
    assert list(df_510_hfq["close"]) == pytest.approx([0.513, 0.495])

    # 5) 多标的顺序与 start/count 尾部窗口语义（start=1, count=1 取倒数第 2 根）
    df_win = get_bars(["sh510010", "sz000001"], "day", start=1, count=1, adjust="none", config=cfg, session=fake_ddb)
    assert list(df_win["symbol"]) == ["sh510010", "sz000001"]
    assert list(df_win["close"]) == pytest.approx([0.513, 11.30])


def test_apply_xdxr_adjust_ratio_mode_positive_and_return_preserving():
    """验证等比复权 (fq_mode='ratio') 下除权前后涨跌幅严格不变且价格恒正。"""
    bars = pd.DataFrame(
        {
            "symbol": ["sz000001"] * 4,
            "code": ["000001"] * 4,
            "open": [10.0, 10.0, 8.0, 8.4],
            "high": [10.0, 10.0, 8.0, 8.4],
            "low": [10.0, 10.0, 8.0, 8.4],
            "close": [10.0, 10.0, 8.0, 8.4],
            "vol": [1000.0] * 4,
            "amount": [10000.0] * 4,
            "trading_date": pd.to_datetime(["2026-06-10", "2026-06-11", "2026-06-12", "2026-06-15"]),
        }
    )
    # 2026-06-12 每股分红 0.4、每1股送转 0.2（10派4送2），除权基准价 = (10 - 0.4) / 1.2 = 8.0
    # 2026-06-12 收盘 8.0 -> 当日实际零涨跌；2026-06-15 收盘 8.4 -> 上涨 5%
    xdxr = pd.DataFrame(
        {
            "symbol": ["sz000001"],
            "date": pd.to_datetime(["2026-06-12"]),
            "category": [1],
            "fenhong": [0.4],
            "peigujia": [0.0],
            "songzhuangu": [0.2],
            "peigu": [0.0],
            "suogu": [0.0],
        }
    )
    qfq = apply_xdxr_adjust(bars, xdxr, adjust="qfq", fq_mode="ratio")
    hfq = apply_xdxr_adjust(bars, xdxr, adjust="hfq", fq_mode="ratio")
    assert list(qfq["close"]) == pytest.approx([8.0, 8.0, 8.0, 8.4])
    assert list(hfq["close"]) == pytest.approx([10.0, 10.0, 10.0, 10.5])
    assert (qfq["close"] > 0).all()
    assert (hfq["close"] > 0).all()


def test_scheduler_midnight_dedup_and_exception_isolation():
    """验证 Scheduler 同日不重复触发、跨午夜不漏触发且单个任务报错不影响后续运行。"""
    clock = iter(
        [
            _dt("2026-12-04 15:34:59"),  # 周五：首轮建立 _preTime
            _dt("2026-12-04 15:35:01"),  # 跨越 15:35:00 -> 触发一次
            _dt("2026-12-04 15:35:01"),  # 同日同刻不重复触发
            _dt("2026-12-04 23:59:59"),  # 接近午夜
            _dt("2026-12-05 00:00:01"),  # 周六 00:00:01 -> 跨午夜触发 00:00:00 任务
        ]
    )
    calls: list[str] = []

    def boom() -> None:
        calls.append("boom")
        raise RuntimeError("mock network error")

    sched = Scheduler(now_fn=lambda: next(clock))
    sched.addJob(boom, {5}, "15:35:00")
    sched.addJob(lambda: calls.append("ok"), {5}, "15:35:00")
    sched.addJob(lambda: calls.append("midnight"), {6}, "00:00:00")

    for _ in range(5):
        sched.step()

    assert calls == ["boom", "ok", "midnight"]


def test_sync_after_close_orchestrates_universe_bars_and_xdxr(monkeypatch: pytest.MonkeyPatch):
    """验证 sync_after_close 依次触发 create_tables、save_universe、save_history_bar 与 save_xdxr。"""
    from types import SimpleNamespace

    called: list[tuple[str, Any]] = []
    cfg = DdbConfig()

    monkeypatch.setattr("tdx_ddb.scheduler.create_tables", lambda c: called.append(("tables", c)))
    monkeypatch.setattr(
        "tdx_ddb.scheduler.save_universe",
        lambda mkts, config, show_progress: called.append(("universe", list(mkts)))
        or SimpleNamespace(rows=10, elapsed_seconds=0.1),
    )
    monkeypatch.setattr(
        "tdx_ddb.scheduler.save_history_bar",
        lambda **kw: called.append(("bars", (kw["data_types"], kw["periods"], kw["mode"]))) or {},
    )
    monkeypatch.setattr(
        "tdx_ddb.scheduler.save_xdxr",
        lambda types, config, show_progress: called.append(("xdxr", list(types)))
        or SimpleNamespace(
            succeeded_symbols=5,
            target_symbols=5,
            rows_written=20,
            failed_symbols={},
            elapsed_seconds=0.2,
        ),
    )

    sync_after_close(cfg, show_progress=False)
    assert called == [
        ("tables", cfg),
        ("universe", ["sh", "sz"]),
        ("bars", (["stock", "index", "etf"], ["day", "min_1", "min_5", "min_15", "min_30"], "incremental")),
        ("xdxr", ["stock", "etf"]),
    ]


def test_create_tables_with_futures_and_extra(fake_ddb: FakeDdbSession):
    cfg = DdbConfig()
    res = create_tables(cfg, include_futures=True, include_extra=True)
    assert "dfs://tdx_day/fut_day" in res and res["dfs://tdx_day/fut_day"] is True
    assert "dfs://tdx_min/fut_min_1" in res and res["dfs://tdx_min/fut_min_1"] is True
    assert "dfs://tdx_tick/ticks" in res and res["dfs://tdx_tick/ticks"] is True
    assert "dfs://tdx_meta/financial_reports" in res


def test_cross_market_bars_futures_settle_position_and_hk_vol_unit(fake_ddb: FakeDdbSession):
    """解决坑点 4：港股主板 vol 单位与期货 settle/position 单独建表并支持混合读取。"""
    from pytdxdata.models import KlinePeriod
    from tdx_ddb import save_history_bar

    class _FakeCrossMarketTd:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def get_bars(self, symbols, period=KlinePeriod.DAY, **kw):
            sym = symbols if isinstance(symbols, str) else symbols[0]
            if sym == "hk00700":
                return [
                    SecurityBar(
                        market=31, code="00700", open=340.0, high=345.0, low=338.0, close=342.0,
                        vol=100.0, amount=3_420_000.0, year=2026, month=12, day=8, symbol="hk00700",
                    )
                ]
            if sym == "cffex:IFL0":
                return [
                    SecurityBar(
                        market=47, code="IFL0", open=3960.0, high=3990.0, low=3950.0, close=3974.0,
                        vol=500.0, amount=0.0, year=2026, month=12, day=8,
                        symbol="cffex:IFL0", settle=3970.5, position=138000.0,
                    )
                ]
            return []

    cfg = DdbConfig()
    stats = save_history_bar(
        periods=["day"],
        symbols=["hk00700", "cffex:IFL0"],
        td=_FakeCrossMarketTd(),
        config=cfg,
        show_progress=False,
    )
    assert stats["day"].rows_written == 1
    assert stats["fut_day"].rows_written == 1

    # 默认读取（raw vol=100 手）
    raw_df = get_bars(["hk00700", "cffex:IFL0"], "day", config=cfg)
    assert list(raw_df["symbol"]) == ["hk00700", "cffex:IFL0"]
    assert raw_df.loc[raw_df["symbol"] == "hk00700", "vol"].iloc[0] == 100.0
    assert raw_df.loc[raw_df["symbol"] == "cffex:IFL0", "settle"].iloc[0] == 3970.5
    assert raw_df.loc[raw_df["symbol"] == "cffex:IFL0", "position"].iloc[0] == 138000.0

    # 统一换算为股（hk00700 100 手 -> 10000 股）
    norm_df = get_bars(["hk00700", "cffex:IFL0"], "day", normalize_vol=True, config=cfg)
    assert norm_df.loc[norm_df["symbol"] == "hk00700", "vol"].iloc[0] == 10000.0
    assert norm_df.loc[norm_df["symbol"] == "cffex:IFL0", "vol"].iloc[0] == 500.0


def test_extra_datasets_roundtrip_and_idempotency(fake_ddb: FakeDdbSession):
    """验证建议 1、2 全部新增表存盘、读取与幂等重刷。"""
    from pytdxdata.models import (
        AuctionItem,
        BoardInfo,
        CapitalFlow,
        FinanceRecord,
        FinancialFileInfo,
        FinancialRecord,
        IndexTradeStats,
        IndustryInfo,
        MinuteBar,
        MinuteTradeStat,
        ServerInfo,
        SymbolSnapshot,
        TdxBlock,
        TransactionRecord,
        UnusualItem,
    )
    from tdx_ddb import (
        get_auction,
        get_block_members,
        get_boards,
        get_capital_flow,
        get_daily_snapshot,
        get_finance_snapshot,
        get_financial_reports,
        get_index_members,
        get_index_trade_stats,
        get_industry_history,
        get_minutes,
        get_ticks,
        get_unusual,
        save_auction,
        save_block_members,
        save_boards,
        save_capital_flow,
        save_daily_snapshot,
        save_finance_snapshot,
        save_financial_reports,
        save_index_members,
        save_index_trade_stats,
        save_industry_history,
        save_minutes,
        save_ticks,
        save_unusual,
    )

    class _FakeAllExtraTd:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def get_server_info(self):
            return ServerInfo(date=20261208, last_trade_date=20261207, sessions=[])

        async def get_ticks(self, sym, **kw):
            return [
                TransactionRecord(market=0, code="000001", time="09:30:01", price=12.1, vol=50, trade_count=3, bs_flag=1, symbol="sz000001"),
                TransactionRecord(market=0, code="000001", time="09:30:01", price=12.2, vol=30, trade_count=2, bs_flag=0, symbol="sz000001"),
            ]

        async def get_auction(self, syms):
            return [AuctionItem(time="09:25:00", price=12.15, matched=1000, unmatched=200, symbol="sz000001")]

        async def get_minutes(self, syms, **kw):
            return [MinuteBar(price=12.15, vol=100.0, avg_price=12.14, hour=9, minute=31, symbol="sz000001", market=0, code="000001", date=20261208)]

        async def get_capital_flow(self, syms):
            return [CapitalFlow(market=0, code="000001", main_buy=1e7, main_sell=8e6, retail_buy=5e6, retail_sell=6e6, buy5=3e6, sell5=2e6, big5=2e6, mid5=1e6, symbol="sz000001")]

        async def get_snapshot(self, syms):
            return [SymbolSnapshot(market=0, code="000001", name="平安银行", date=20261208, time=150000, activity=10, pre_close=12.1, open=12.12, high=12.25, low=12.02, close=12.18, vol=1000.0, amount=12180.0, turnover=1.25, avg_price=12.18, symbol="sz000001")]

        async def get_unusual(self, **kw):
            return [UnusualItem(market=0, code="000001", name="平安银行", type=1, desc="大笔买入", value=500.0, time="09:35:00", symbol="sz000001")]

        async def get_index_trade_stats(self, idx, **kw):
            return IndexTradeStats(
                index="sh000300", date=20261208, member_count=300, active_members=298, trade_count_members=298,
                minutes=[MinuteTradeStat(time="09:31", volume=1000.0, trade_count=500, amount=1e7)],
            )

        async def get_finance(self, syms):
            return [FinanceRecord(market=0, code="000001", liutong_guben=100000.0, zong_guben=120000.0, updated_date=20261201, ipo_date=19910403, jing_lirun=50000.0, symbol="sz000001")]

        async def get_financial_file_infos(self):
            return [FinancialFileInfo(filename="gpcw20260930.zip", hash="abc123", filesize=1024)]

        async def get_financial_records_parsed(self, fn):
            return [FinancialRecord(code="000001", market=0, report_date=20260930, fields=[1.25, 2.5])]

        async def get_industry_map(self):
            return {"000001": IndustryInfo(code="000001", tdx_industry="T01", sw_industry="S01")}

        async def get_block_parsed(self, fn):
            return [TdxBlock(name="银行", category=0, count=1, codes=["000001"])]

        async def get_boards(self, kind="industry", count=10000):
            return [BoardInfo(market=1, code="880471", name="银行", price=1000.0, rise_speed=0.5, pre_close=995.0, symbol="sh880471")]

        async def get_index_members(self, idx):
            return [
                type("Q", (), {"market": 0, "code": "000001", "name": "平安银行", "price": 12.18, "pre_close": 12.19, "symbol": "sz000001"})()
            ]

    cfg = DdbConfig()
    td = _FakeAllExtraTd()

    # 同秒 2 条 tick 均应保留，且重复刷盘不会翻倍
    save_ticks(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    save_ticks(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert len(get_ticks("sz000001", config=cfg)) == 2

    save_auction(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert len(get_auction("sz000001", config=cfg)) == 1

    save_minutes(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert get_minutes("sz000001", config=cfg)["avg_price"].iloc[0] == 12.14

    save_capital_flow(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert get_capital_flow("sz000001", config=cfg)["main_buy"].iloc[0] == 1e7

    save_daily_snapshot(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert get_daily_snapshot("sz000001", config=cfg)["turnover"].iloc[0] == 1.25

    save_unusual(date="2026-12-08", td=td, config=cfg)
    assert len(get_unusual("sz000001", config=cfg)) == 1

    save_index_trade_stats(["sh000300"], date="2026-12-08", td=td, config=cfg)
    assert get_index_trade_stats("sh000300", config=cfg)["trade_count"].iloc[0] == 500

    save_finance_snapshot(symbols=["sz000001"], date="2026-12-08", td=td, config=cfg, show_progress=False)
    assert get_finance_snapshot("sz000001", config=cfg)["liutong_guben"].iloc[0] == 100000.0

    # 专业财报 MD5 幂等跳过验证
    st1 = save_financial_reports(td=td, config=cfg, show_progress=False)
    st2 = save_financial_reports(td=td, config=cfg, show_progress=False)
    assert st1.rows_written == 1 and st2.target_count == 0
    rep_df = get_financial_reports("sz000001", config=cfg)
    assert rep_df["fields"].iloc[0] == [1.25, 2.5]

    # 上游返回空记录时应计入 failed_items 而非静默成功
    async def _empty_gpcw(fn):
        return []

    monkeypatch_td_empty = type(td)
    orig_fn = monkeypatch_td_empty.get_financial_records_parsed
    monkeypatch_td_empty.get_financial_records_parsed = staticmethod(_empty_gpcw)
    try:
        st_err = save_financial_reports(td=td, force=True, config=cfg, show_progress=False)
        assert st_err.rows_written == 0 and "gpcw20260930.zip" in st_err.failed_items
    finally:
        monkeypatch_td_empty.get_financial_records_parsed = orig_fn

    save_industry_history(date="2026-12-08", td=td, config=cfg)
    assert get_industry_history("sz000001", trading_date="2026-12-08", config=cfg)["sw_industry"].iloc[0] == "S01"

    save_block_members(["block_zs.dat"], date="2026-12-08", td=td, config=cfg)
    assert get_block_members(board="银行", trading_date="2026-12-08", config=cfg)["symbol"].iloc[0] == "sz000001"

    save_boards(["industry"], date="2026-12-08", td=td, config=cfg)
    assert get_boards("industry", trading_date="2026-12-08", config=cfg)["name"].iloc[0] == "银行"

    save_index_members(["sh000300"], date="2026-12-08", td=td, config=cfg)
    assert get_index_members("sh000300", trading_date="2026-12-08", config=cfg)["symbol"].iloc[0] == "sz000001"


def test_append_dataframe_retries_chunk_in_transaction(monkeypatch: pytest.MonkeyPatch):
    """遇到 DolphinDB 瞬时 ChunkInTransaction 锁冲突时应自动退避重试而非直接崩掉整轮同步。"""
    import dolphindb as ddb

    from tdx_ddb import _helpers

    calls = 0

    class _FlakyAppender:
        def __init__(self, **kw: Any) -> None:
            self.kw = kw

        def append(self, chunk: pd.DataFrame) -> None:
            nonlocal calls
            calls += 1
            if calls <= 2:
                raise RuntimeError(
                    "<ChunkInTransaction>The openChunks operation failed because the chunk "
                    "'/tdx_min/202612M/Key0/94u' is currently locked and in use by transaction 43334. RefId:S00002"
                )

    monkeypatch.setattr(ddb, "TableAppender", _FlakyAppender)
    monkeypatch.setattr(_helpers.time, "sleep", lambda _: None)
    written = _helpers.append_dataframe(None, "dfs://tdx_min", "min_30", pd.DataFrame([{"x": 1}]))
    assert written == 1 and calls == 3
