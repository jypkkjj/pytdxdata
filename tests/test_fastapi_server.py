"""examples/fastapi_server.py 的完整测试（离线 mock 连接，覆盖全部 1.0 接口与路由）。

运行：
    uv run --group demo pytest tests/test_fastapi_server.py -v
"""
from __future__ import annotations

import datetime
import importlib.util
import io
import os
import struct
import time
import zipfile
from pathlib import Path
from unittest import mock

import pytest

pytest.importorskip("fastapi", reason="demo 依赖组未安装：uv sync --group demo")
pytest.importorskip("httpx", reason="TestClient 需要 httpx")

from fastapi.testclient import TestClient

from pytdxdata.models import (
    AuctionItem,
    BelongBoard,
    BoardInfo,
    CapitalFlow,
    FinanceRecord,
    MemberQuote,
    MinuteBar,
    SecurityBar,
    SecurityInfo,
    SecurityQuote,
    ServerInfo,
    SymbolSnapshot,
    TransactionRecord,
    UnusualItem,
    XdxrRecord,
)

_BASE_DATE = datetime.date(2026, 11, 27)
_QUOTE_FIELDS = {
    "0x0": 9.8, "0x1": 9.9, "0x2": 10.2, "0x3": 9.7, "0x4": 10.0,
    "0x5": 1000.0, "0x6": 1.0, "0x7": 1_000_000.0, "0x38": 5000.0,
}


def _load_server_module():
    path = Path(__file__).resolve().parent.parent / "examples" / "fastapi_server.py"
    spec = importlib.util.spec_from_file_location("fastapi_server", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _mk_bar(market: int, code: str, offset: int) -> SecurityBar:
    d = _BASE_DATE - datetime.timedelta(days=offset)
    return SecurityBar(
        market=market, code=code, open=10.0, high=10.5, low=9.5,
        close=10.0 + (offset % 5) * 0.1, vol=1000.0, amount=10000.0,
        year=d.year, month=d.month, day=d.day, hour=9, minute=30,
    )


def _make_block_dat() -> bytes:
    out = bytearray(384)
    out += struct.pack("<H", 1)
    rec = bytearray()
    rec += "银行".encode("gbk")[:9].ljust(9, b"\x00")
    rec += struct.pack("<HH", 1, 1)
    area = bytearray(2800)
    area[0:7] = "000001".encode("ascii").ljust(7, b"\x00")
    rec += area
    out += rec
    return bytes(out)


def _make_financial_zip() -> bytes:
    entry = struct.pack("<6sBL", b"600000", 1, 31)
    header = struct.pack("<1hI1H3L", 0, 20260331, 1, 0, 8, 0)
    dat = header + entry + struct.pack("<2f", 1.0, 2.0)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("gpcw.dat", dat)
    return buf.getvalue()


class _FileMeta:
    __slots__ = ("flag", "md5", "offset", "size")

    def __init__(self, offset=0, size=4, flag=0, md5=""):
        self.offset, self.size, self.flag, self.md5 = offset, size, flag, md5


class _BlockMeta:
    __slots__ = ("filename", "md5", "size")

    def __init__(self, size=4, md5="", filename=""):
        self.size, self.md5, self.filename = size, md5, filename


class _F10Cat:
    __slots__ = ("filename", "length", "name", "start")

    def __init__(self, name="最新提示", filename="600000.txt", start=0, length=12):
        self.name, self.filename, self.start, self.length = name, filename, start, length


def _dispatch(cmd):
    n = type(cmd).__name__
    market = getattr(cmd, "market", 1)
    code = getattr(cmd, "code", "600000")
    start = getattr(cmd, "start", 0)
    count = getattr(cmd, "count", 100) or 100

    if n == "GetSecurityCountCmd":
        return 8
    if n == "GetSecurityListCmd":
        return [SecurityInfo(market=market, code="600000", name="浦发银行",
                             volunit=100, decimal_point=2, pre_close=10.0)]
    if n in ("GetSecurityBarsCmd", "GetIndexBarsCmd", "MacKlineCmd"):
        hi = min(start + count, 2000)
        return [_mk_bar(market, code, i) for i in range(start, hi)]
    if n == "GetExInstrumentBarsCmd":
        return [{"year": 2026, "month": 11, "day": 27, "hour": 9, "minute": 30,
                 "open": 10.0, "high": 10.5, "low": 9.5, "close": 10.0, "trade": 1000}]
    if n == "GetSecurityQuotesCmd":
        return [
            SecurityQuote(
                market=m, code=c, price=10.0, pre_close=9.8, open=9.9,
                high=10.2, low=9.7, vol=1000.0, amount=1_000_000.0, s_vol=10.0,
                b_vol=12.0, bid=[(9.99, 100.0)] * 5, ask=[(10.01, 100.0)] * 5,
            )
            for m, c in cmd.stocks
        ]
    if n == "MacSymbolQuotesCmd":
        return [MemberQuote(market=m, code=c, name="测试", fields=dict(_QUOTE_FIELDS))
                for m, c in cmd.stocks]
    if n == "MacBoardMembersQuotesCmd":
        return [MemberQuote(market=1, code="600000", name="浦发银行", fields=dict(_QUOTE_FIELDS))]
    if n == "GetExInstrumentQuoteCmd":
        return {"bid": [(10.0, 5.0)], "ask": [(10.1, 3.0)]}
    if n == "MacTransactionCmd":
        return [TransactionRecord(market=market, code=code, time="09:30:00",
                                  price=10.0, vol=100.0, trade_count=3, bs_flag=0)]
    if n in ("GetExTransactionDataCmd", "GetExHistoryTransactionDataCmd"):
        return [{"minutes": 570, "price": 10.0, "vol": 100.0, "direction": 0, "zengcang": 1.0}]
    if n == "MacTickChartCmd":
        return [MinuteBar(price=10.0 + i * 0.1, vol=100.0, avg_price=10.0, hour=9, minute=30 + i)
                for i in range(3)]
    if n == "SymbolTickChartCmd":
        return [{"minutes": 570, "price": 10.0, "vol": 100.0, "avg": 10.0, "momentum": 0.1}]
    if n == "MacChartSamplingCmd":
        return [99.0, 98.0]
    if n == "MacSymbolInfoCmd":
        return SymbolSnapshot(
            market=market, code=code, name="浦发银行", date=20261127, time=930,
            activity=1, pre_close=9.8, open=9.9, high=10.2, low=9.7,
            close=10.0, vol=1000.0, amount=1_000_000.0, turnover=1.0, avg_price=10.0)
    if n == "MacAuctionCmd":
        return [AuctionItem(time="09:25:00", price=10.0, matched=100, unmatched=0)]
    if n == "MacCapitalFlowCmd":
        return CapitalFlow(market=market, code=code, main_buy=10.0, main_sell=5.0,
                           retail_buy=2.0, retail_sell=1.0, buy5=3.0, sell5=2.0,
                           big5=4.0, mid5=1.0)
    if n == "GetXdxrInfoCmd":
        return [XdxrRecord(market=market, code=code, year=2025, month=6, day=1,
                           category=1, name="除权除息")]
    if n == "GetFinanceInfoCmd":
        return FinanceRecord(market=market, code=code, zong_guben=100000.0)
    if n == "GetCompanyInfoCategoryCmd":
        return [_F10Cat()]
    if n == "GetCompanyInfoContentCmd":
        return "公司资料正文内容"
    if n == "MacUnusualCmd":
        return [UnusualItem(market=market, code="600000", name="浦发银行", type=1,
                            desc="大笔买入", value=100.0, time="09:31:00")]
    if n == "MacServerInfoCmd":
        return ServerInfo(date=20261127, last_trade_date=20261126, sessions=[(570, 690)])
    if n == "MacKlineOffsetCmd":
        return (2000, 100)
    if n == "MacBoardListCmd":
        return [BoardInfo(market=1, code="881001", name="银行", price=110.0,
                          rise_speed=0.1, pre_close=100.0)]
    if n == "MacBelongBoardCmd":
        return [BelongBoard(market=market, board_code="881001", board_name="银行",
                            close=110.0, pre_close=100.0)]
    if n == "MacFileListCmd":
        return _FileMeta(size=4)
    if n == "GetBlockInfoMetaCmd":
        return _BlockMeta(size=len(_make_block_dat()))
    if n == "GetBlockInfoCmd":
        return _make_block_dat()
    if n == "GetReportFileCmd":
        fn = getattr(cmd, "filename", "")
        if fn == "tdxhy.cfg":
            return "1|600000|T01|||S01\n0|000001|T02|||S02\n".encode("gbk")
        if fn == "tdxfin/gpcw.txt":
            return b"gpcw20260331.zip,abc,1024\n"
        return _make_financial_zip()
    if n == "MacFileDownloadCmd":
        return b"raw_bytes"
    if n == "GetExInstrumentCountCmd":
        return 2
    if n == "GetExInstrumentInfoCmd":
        return [{"market": 31, "code": "00700", "name": "腾讯控股", "desc": "港股"},
                {"market": 74, "code": "AAPL", "name": "苹果", "desc": "美股"}]
    return []


class _MockConn:
    def __init__(self, host="h", port=7709, timeout=3.0, *args, **kwargs):
        self.host = host
        self.server = host
        self.port = port
        self.timeout = timeout
        self.alive = True
        self.last_used = time.monotonic()

    async def connect(self) -> None:
        self.alive = True

    async def close(self) -> None:
        self.alive = False

    async def ping(self):
        return 0.01

    async def execute(self, cmd):
        self.last_used = time.monotonic()
        return _dispatch(cmd)

    async def execute_pipeline(self, cmds):
        self.last_used = time.monotonic()
        return [_dispatch(c) for c in cmds]


@pytest.fixture(scope="module")
def server_mod():
    return _load_server_module()


@pytest.fixture(scope="module")
def client(server_mod, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("fastapi_tdx")
    old_cwd = Path.cwd()
    os.chdir(tmp)
    try:
        with (
            mock.patch("pytdxdata.api.get_standard_hosts", return_value=["s1"]),
            mock.patch("pytdxdata.api.get_mac_hosts", return_value=["m1"]),
            mock.patch("pytdxdata.api.get_ex_hosts", return_value=["e1"]),
            mock.patch("pytdxdata.pool.pool.TdxConnection", new=_MockConn),
            mock.patch("pytdxdata.pool.ex_pool.ExTdxConnection", new=_MockConn),
            mock.patch("pytdxdata.pool.pool.schedule_probe", return_value=None),
            mock.patch.object(server_mod, "TdxConnection", new=_MockConn),
            mock.patch.object(server_mod, "ExTdxConnection", new=_MockConn),
            TestClient(server_mod.app) as c,
        ):
            yield c
    finally:
        os.chdir(old_cwd)


# ---------- 健康检查 / 元信息 / 小数位 ----------

def test_health_and_meta(client):
    h = client.get("/health").json()
    assert h["status"] == "ok" and h["version"] == "1.0.0"

    nat = client.get("/meta/native").json()
    assert "has_native" in nat and "parquet_schema_version" in nat

    fields_all = client.get("/meta/fields").json()
    assert "fields" in fields_all and "conventions" in fields_all
    f_close = client.get("/meta/fields?name=close").json()
    assert f_close["name"] == "close"
    assert client.get("/meta/fields?name=no_such_field").status_code == 404
    assert client.get("/meta/fields?section=conventions").status_code == 200


def test_decimal_points(client, tmp_path, monkeypatch):
    monkeypatch.setenv("PYPYTDX_DATA_CACHE_DIR", str(tmp_path))
    st = client.get("/decimal-points/status")
    assert st.status_code == 200 and "source" in st.json()

    sync_resp = client.post("/decimal-points/sync?markets=sh,sz")
    assert sync_resp.status_code == 200
    assert "prefixes" in sync_resp.json()


# ---------- 标的 / 报价 / 快照 / 竞价 / 资金流 ----------

def test_universe_and_quotes(client):
    u = client.get("/universe?market=sz&limit=1").json()
    assert u["returned"] == 1 and u["items"][0]["code"] == "600000" and u["items"][0]["name"] == "测试"
    uf = client.get("/universe?market=sz&limit=1&full_names=false").json()
    assert uf["returned"] == 1 and uf["items"][0]["name"] == "浦发银行"

    q = client.get("/quotes?symbols=sh600000,sz000001,hk00700").json()
    assert len(q) == 3
    assert {"symbol", "price", "bid", "ask"} <= set(q[0])

    qf = client.get("/quotes?symbols=sh600000&fields=0x00,0x04,0x38&pipeline=false").json()
    assert len(qf) == 1 and qf[0]["name"] == "测试"

    assert len(client.get("/snapshot?symbols=sh600000").json()) == 1
    assert len(client.get("/auction?symbols=sh600000").json()) == 1
    assert len(client.get("/capital-flow?symbols=sh600000").json()) == 1


# ---------- K线 / 指标 ----------

def test_kline_single_and_batch(client):
    bars = client.get("/kline/sh600000?period=day&count=5").json()
    assert len(bars) == 5
    assert {"symbol", "datetime", "trading_date", "open", "high", "low", "close", "vol", "amount", "settle", "position"} <= set(bars[0])

    hk = client.get("/kline/hk00700?period=day&count=3").json()
    assert len(hk) == 1

    batch = client.get("/kline?symbols=sh600000,sz000001&period=day&count=4&pipeline=1").json()
    assert len(batch) == 8

    dated = client.get("/kline/sh600000?period=day&start_date=2026-11-20&end_date=2026-11-27").json()
    assert isinstance(dated, list)


def test_ddb_bars_single_and_batch(client, server_mod, monkeypatch):
    import pandas as pd

    captured = []

    def fake_ddb_get_bars(symbols, period, **kwargs):
        captured.append(((symbols, period), kwargs))
        if period.name.startswith("MIN_"):
            return pd.DataFrame([
                {
                    "symbol": "sz000001",
                    "code": "000001",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.9,
                    "close": 10.1,
                    "vol": 1000.0,
                    "amount": 10100.0,
                    "datetime": pd.Timestamp("2026-11-27 14:55:00"),
                    "trading_date": pd.Timestamp("2026-11-27"),
                }
            ])
        return pd.DataFrame([
            {
                "symbol": "sz000001",
                "code": "000001",
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "close": 10.25,
                "vol": 5000.0,
                "amount": float("nan"),
                "trading_date": pd.Timestamp("2026-11-27"),
            }
        ])

    monkeypatch.setattr(server_mod, "ddb_get_bars", fake_ddb_get_bars)

    resp = client.get(
        "/ddb/bars/sz000001?period=day&start=1&count=5&adjust=qfq&fq_mode=ratio&round_digits=2"
    )
    assert resp.status_code == 200
    rows = resp.json()
    assert rows == [
        {
            "symbol": "sz000001",
            "code": "000001",
            "open": 10.0,
            "high": 10.5,
            "low": 9.8,
            "close": 10.25,
            "vol": 5000.0,
            "amount": None,
            "trading_date": "2026-11-27",
        }
    ]
    assert captured[0][0][0] == "sz000001"
    assert captured[0][1]["count"] == 5
    assert captured[0][1]["start"] == 1
    assert captured[0][1]["fq_mode"] == "ratio"
    assert captured[0][1]["round_digits"] == 2

    batch = client.get(
        "/ddb/bars?symbols=sz000001,sh600000&period=min_5&start_date=2026-11-20&end_date=2026-11-27"
    )
    assert batch.status_code == 200
    b_rows = batch.json()
    assert b_rows[0]["datetime"] == "2026-11-27 14:55:00"
    assert b_rows[0]["trading_date"] == "2026-11-27"
    assert captured[1][0][0] == ["sz000001", "sh600000"]
    assert captured[1][1]["start_date"] == datetime.datetime.fromisoformat("2026-11-20")
    assert captured[1][1]["end_date"] == datetime.datetime.fromisoformat("2026-11-27")


def test_ddb_universe(client, server_mod, monkeypatch):
    import pandas as pd

    captured = []

    def fake_ddb_get_universe(market=None, *, data_types=None, symbols=None, **kwargs):
        captured.append(((market, data_types, symbols), kwargs))
        if market == "foo":
            raise ValueError("未知市场: foo")
        if data_types and "other" in data_types:
            raise ValueError("不支持的 data_types='other'")
        return pd.DataFrame([
            {
                "market": "sh",
                "code": "600000",
                "name": "浦发银行",
                "volunit": 100,
                "decimal_point": 2,
                "pre_close": 10.0,
                "symbol": "sh600000",
                "kind": "",
            },
            {
                "market": "sz",
                "code": "000001",
                "name": "平安银行",
                "volunit": 100,
                "decimal_point": 2,
                "pre_close": 11.2,
                "symbol": "sz000001",
                "kind": "",
            },
            {
                "market": "sz",
                "code": "159585",
                "name": "软件ETF富国",
                "volunit": 100,
                "decimal_point": 3,
                "pre_close": float("nan"),
                "symbol": "sz159585",
                "kind": "",
            },
        ])

    monkeypatch.setattr(server_mod, "ddb_get_universe", fake_ddb_get_universe)

    resp = client.get("/ddb/universe?market=sh,sz&data_types=stock,etf&offset=1&limit=1")
    assert resp.status_code == 200
    body = resp.json()
    assert body["market"] == "sh,sz"
    assert body["data_types"] == "stock,etf"
    assert body["total"] == 3
    assert body["returned"] == 1
    assert body["items"][0]["symbol"] == "sz000001"
    assert captured[0][0] == (["sh", "sz"], ["stock", "etf"], None)

    resp_all = client.get("/ddb/universe?symbols=sz159585&limit=0")
    assert resp_all.status_code == 200
    assert resp_all.json()["total"] == 3
    assert resp_all.json()["items"][2]["pre_close"] is None
    assert captured[1][0] == ("all", None, ["sz159585"])

    resp_type = client.get("/ddb/universe?market=stock,etf&limit=10")
    assert resp_type.status_code == 200
    assert captured[2][0] == (["stock", "etf"], None, None)

    resp_single_type = client.get("/ddb/universe?market=all,etf")
    assert resp_single_type.status_code == 200
    assert captured[3][0] == (["all", "etf"], None, None)

    assert client.get("/ddb/universe?market=foo").status_code == 400
    assert client.get("/ddb/universe?data_types=other").status_code == 400


def test_ddb_extra_read_and_sync_endpoints(client, server_mod, monkeypatch):
    import pandas as pd

    monkeypatch.setattr(
        server_mod,
        "ddb_get_financial_reports",
        lambda *a, **kw: pd.DataFrame([
            {
                "symbol": "sz000001",
                "market": 0,
                "code": "000001",
                "report_date": pd.Timestamp("2026-09-30"),
                "field_count": 2,
                "fields": [1.25, 2.5],
            }
        ]),
    )
    rep = client.get("/ddb/financial-reports?symbols=sz000001")
    assert rep.status_code == 200
    assert rep.json()[0]["report_date"] == "2026-09-30"
    assert rep.json()[0]["fields"] == [1.25, 2.5]

    monkeypatch.setattr(
        server_mod,
        "ddb_get_capital_flow",
        lambda *a, **kw: pd.DataFrame([
            {"symbol": "sz000001", "code": "000001", "main_buy": 100.0, "trading_date": pd.Timestamp("2026-12-08")}
        ]),
    )
    cf = client.get("/ddb/capital-flow?symbols=sz000001")
    assert cf.status_code == 200 and cf.json()[0]["main_buy"] == 100.0

    monkeypatch.setattr(
        server_mod,
        "ddb_get_ticks",
        lambda *a, **kw: pd.DataFrame([
            {"symbol": "hk00700", "price": 340.0, "vol": 1000.0, "datetime": pd.Timestamp("2026-12-08 10:00:00"), "trading_date": pd.Timestamp("2026-12-08")}
        ]),
    )
    tk = client.get("/ddb/ticks/hk00700?normalize_vol=true")
    assert tk.status_code == 200 and tk.json()[0]["vol"] == 1000.0

    async def fake_sync(**kw):
        return {"rows_written": 5}

    monkeypatch.setattr(server_mod, "async_save_capital_flow", fake_sync)
    # 同步路由在注册表查找，测试未知数据集报错 404
    assert client.post("/ddb/sync/unknown_ds").status_code == 404


def test_indicators_single_and_batch(client):
    sets = client.get('/indicators/sh600000?indicators=MACD,KDJ,MA&count=5&params={"MA":{"period":3}}').json()
    assert len(sets) == 1 and len(sets[0]["bars"]) == 5
    for k in ("DIF", "DEA", "MACD", "K", "D", "J", "MA"):
        assert k in sets[0]["indicators"]

    batch = client.get("/indicators?symbols=sh600000,sz000001&indicators=RSI&count=5").json()
    assert len(batch) == 2


# ---------- 逐笔 / 分时 ----------

def test_ticks_and_minutes(client):
    t1 = client.get("/ticks/sh600000?count=10&start=0").json()
    assert t1 and {"time", "price", "vol", "bs_flag"} <= set(t1[0])
    t2 = client.get("/ticks?symbols=sh600000,hk00700&count=0").json()
    assert len(t2) == 2

    m1 = client.get("/minutes/sh600000").json()
    assert m1 and {"price", "vol", "avg_price", "hour", "minute", "datetime", "trading_date"} <= set(m1[0])
    m2 = client.get("/minutes?symbols=sh600000,hk00700&sampling=true").json()
    assert [x["price"] for x in m2] == [10.0, 10.1, 10.2, 99.0, 98.0]


# ---------- 基本面 ----------

def test_company_endpoints(client):
    assert len(client.get("/xdxr/sh600000").json()) == 1
    assert len(client.get("/xdxr?symbols=sh600000,sz000001").json()) == 2

    fin = client.get("/finance/sh600000").json()
    assert len(fin) == 1 and "zong_guben" in fin[0]
    assert len(client.get("/finance?symbols=sh600000,sz000001").json()) == 2

    pl = client.get("/price-limits/sz000001?pre_close=10.0").json()
    assert pl["limit_up"] == 11.0 and pl["limit_down"] == 9.0
    pl_auto = client.get("/price-limits/sz000001").json()
    assert pl_auto["pre_close"] == 9.8 and pl_auto["limit_up"] == 10.78

    cat = client.get("/f10/sh600000").json()
    assert cat[0]["filename"] == "600000.txt"
    body = client.get("/f10/sh600000?section=600000.txt&offset=0&length=12").json()
    assert body["content"] == "公司资料正文内容"


# ---------- 市场 / 板块 / 指数 ----------

def test_market_boards_and_index(client):
    stat = client.get("/market-stat").json()
    assert stat["up_count"] == 10

    assert isinstance(client.get("/unusual?market=all&count=10").json(), list)
    assert client.get("/server-info").json()["date"] == 20261127
    off = client.get("/kline-offset?offset=0&count=1").json()
    assert off["total"] == 2000 and off["returned"] == 100

    assert len(client.get("/boards?kind=industry").json()) >= 1
    assert len(client.get("/board/members/881001?count=5&sort_type=0&fields=0x04").json()) >= 1
    assert len(client.get("/board/of/sz000001").json()) >= 1
    assert len(client.get("/board/of?symbols=sz000001,sh600000").json()) >= 2
    assert client.get("/board/summary/881001").json()["member_count"] >= 1
    assert len(client.get("/board/ranking?kind=industry&top_n=5").json()) >= 1
    assert len(client.get("/board/change-ranking?kind=industry&days=5&top_n=5").json()) >= 1

    idx_mem = client.get("/index/members/000016").json()
    assert idx_mem and idx_mem[0]["symbol"]

    idx_st = client.get("/index/trade-stats/000016?cumulative=true").json()
    assert idx_st["index"] == "sh000016" and idx_st["cumulative"]

    idx_multi = client.get("/index/trade-stats-multi/000016?dates=20261126,today").json()
    assert len(idx_multi) == 2 and idx_multi[0]["date"] == 20261126 and idx_multi[1]["date"] is None


# ---------- 服务器文件 ----------

def test_server_files(client):
    raw_resp = client.get("/file/tdxhy.cfg")
    assert raw_resp.status_code == 200 and b"600000" in raw_resp.content

    blocks = client.get("/block/block_zs.dat").json()
    assert blocks and blocks[0]["name"] == "银行"

    ind = client.get("/industry-map?codes=600000,000001").json()
    assert ind["returned"] == 2 and "600000" in ind["items"]

    fl = client.get("/financial/list").json()
    assert fl[0]["filename"] == "gpcw20260331.zip"

    fr = client.get("/financial/records/gpcw20260331.zip?code=600000").json()
    assert fr["total"] == 1 and fr["items"][0]["code"] == "600000"


# ---------- 1.0 导出：Parquet / Arrow / DataFrame ----------

def test_exports_and_frames(client):
    from pytdxdata._native import HAS_NATIVE

    pq_q = client.get("/export/quotes.parquet?symbols=sh600000,sz000001")
    if HAS_NATIVE:
        assert pq_q.status_code == 200
        assert pq_q.content[:4] == b"PAR1"
    else:
        assert pq_q.status_code == 501

    pq_k = client.get("/export/kline.parquet?symbols=sh600000&count=3")
    arr_q = client.get("/export/quotes.arrow?symbols=sh600000")
    arr_k = client.get("/export/kline.arrow?symbols=sh600000&count=3")
    try:
        import pyarrow  # noqa: F401
    except ImportError:
        assert pq_k.status_code == 501
        assert arr_q.status_code == 501
        assert arr_k.status_code == 501
    else:
        assert pq_k.status_code == 200 and pq_k.content[:4] == b"PAR1"
        assert arr_q.status_code == 200 and arr_k.status_code == 200

    for backend in ("polars", "pandas"):
        fr = client.get(f"/frames/kline?symbols=sh600000&count=3&backend={backend}")
        assert fr.status_code == 200
        data = fr.json()
        assert data["backend"] == backend and data["row_count"] == 3
        assert "trading_date" in data["columns"]


# ---------- 1.0 基础协议层 raw (41 Cmds) ----------

def test_raw_endpoints(client):
    cmds = client.get("/raw/commands").json()
    assert cmds["total"] == 41

    r1 = client.post("/raw/get_security_quotes", json={"stocks": [[1, "600000"]]})
    assert r1.status_code == 200
    assert r1.json()["channel"] == "std"
    assert r1.json()["result"][0]["code"] == "600000"

    r2 = client.post("/raw/mac_server_info", json={})
    assert r2.status_code == 200 and r2.json()["result"]["date"] == 20261127

    r3 = client.post("/raw/get_ex_instrument_count", json={})
    assert r3.status_code == 200 and r3.json()["result"] == 2

    assert client.post("/raw/nonexistent_cmd", json={}).status_code == 404
    assert client.post("/raw/get_security_quotes", json={}).status_code == 400


# ---------- 错误处理：400 / 422 ----------

@pytest.mark.parametrize("path", [
    "/kline/xx999",
    "/kline/sh600000?period=bad",
    "/kline/sh600000?adjust=bad",
    "/kline/sh600000?start_date=not-a-date",
    "/ddb/bars/xx999",
    "/ddb/bars/sh600000?period=bad",
    "/ddb/bars/sh600000?adjust=bad",
    "/ddb/bars/sh600000?fq_mode=bad",
    "/ddb/bars/sh600000?start_date=not-a-date",
    "/ddb/universe?market=",
    "/ddb/universe?data_types=",
    "/ddb/universe?symbols=xx999",
    "/quotes?symbols=xx999",
    "/quotes?symbols=sh600000&fields=zz",
    "/minutes/xx999",
    "/universe?market=foo",
    "/indicators/sh600000?indicators=XXX",
    "/indicators/sh600000?params=not-json",
    "/unusual?market=hk",
    "/boards?kind=bad",
    "/block/etc_passwd.txt",
    "/financial/records/evil.zip",
    "/f10/hk00700",
    "/price-limits/hk00700?pre_close=10",
    "/frames/kline?symbols=sh600000&backend=spark",
    "/index/trade-stats-multi/000016?dates=bad",
])
def test_bad_params_400(client, path):
    resp = client.get(path)
    assert resp.status_code == 400, f"{path} -> {resp.status_code}: {resp.text[:200]}"
    assert "detail" in resp.json()


def test_quotes_missing_symbols_422(client):
    assert client.get("/quotes").status_code == 422
