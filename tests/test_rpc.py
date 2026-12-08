"""examples/rpc_server.py 与 examples/rpc_client.py 的端到端测试（离线 mock 连接，覆盖全部 1.0 接口）。"""
from __future__ import annotations

import ast
import asyncio
import datetime
import importlib.util
import io
import struct
import sys
import threading
import time
import zipfile
from pathlib import Path
from unittest import mock

import pytest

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

_ROOT = Path(__file__).resolve().parent.parent
_BASE_DATE = datetime.date(2026, 11, 27)
_QUOTE_FIELDS = {
    "0x0": 9.8,
    "0x1": 9.9,
    "0x2": 10.2,
    "0x3": 9.7,
    "0x4": 10.0,
    "0x5": 1000.0,
    "0x6": 1.0,
    "0x7": 1_000_000.0,
    "0x38": 5000.0,
}


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _mk_bar(market: int, code: str, offset: int) -> SecurityBar:
    d = _BASE_DATE - datetime.timedelta(days=offset)
    return SecurityBar(
        market=market,
        code=code,
        open=10.0,
        high=10.5,
        low=9.5,
        close=10.0 + (offset % 5) * 0.1,
        vol=1000.0,
        amount=10000.0,
        year=d.year,
        month=d.month,
        day=d.day,
        hour=9,
        minute=30,
    )


def _make_block_dat() -> bytes:
    out = bytearray(384)
    out += struct.pack("<H", 1)
    rec = bytearray()
    rec += "银行".encode("gbk")[:9].ljust(9, b"\x00")
    rec += struct.pack("<HH", 1, 1)
    area = bytearray(2800)
    area[0:7] = b"000001".ljust(7, b"\x00")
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
        return [
            SecurityInfo(
                market=market,
                code="600000",
                name="浦发银行",
                volunit=100,
                decimal_point=2,
                pre_close=10.0,
            )
        ]
    if n in ("GetSecurityBarsCmd", "GetIndexBarsCmd", "MacKlineCmd"):
        hi = min(start + count, 2000)
        return [_mk_bar(market, code, i) for i in range(start, hi)]
    if n == "GetExInstrumentBarsCmd":
        return [
            {
                "year": 2026,
                "month": 11,
                "day": 27,
                "hour": 9,
                "minute": 30,
                "open": 10.0,
                "high": 10.5,
                "low": 9.5,
                "close": 10.0,
                "trade": 1000,
            }
        ]
    if n == "GetSecurityQuotesCmd":
        return [
            SecurityQuote(
                market=m,
                code=c,
                price=10.0,
                pre_close=9.8,
                open=9.9,
                high=10.2,
                low=9.7,
                vol=1000.0,
                amount=1_000_000.0,
                s_vol=10.0,
                b_vol=12.0,
                bid=[(9.99, 100.0)] * 5,
                ask=[(10.01, 100.0)] * 5,
            )
            for m, c in cmd.stocks
        ]
    if n == "MacSymbolQuotesCmd":
        return [
            MemberQuote(market=m, code=c, name="测试", fields=dict(_QUOTE_FIELDS))
            for m, c in cmd.stocks
        ]
    if n == "MacBoardMembersQuotesCmd":
        return [MemberQuote(market=1, code="600000", name="浦发银行", fields=dict(_QUOTE_FIELDS))]
    if n == "GetExInstrumentQuoteCmd":
        return {"bid": [(10.0, 5.0)], "ask": [(10.1, 3.0)]}
    if n == "MacTransactionCmd":
        return [
            TransactionRecord(
                market=market,
                code=code,
                time="09:30:00",
                price=10.0,
                vol=100.0,
                trade_count=3,
                bs_flag=0,
            )
        ]
    if n in ("GetExTransactionDataCmd", "GetExHistoryTransactionDataCmd"):
        return [{"minutes": 570, "price": 10.0, "vol": 100.0, "direction": 0, "zengcang": 1.0}]
    if n == "MacTickChartCmd":
        return [
            MinuteBar(price=10.0 + i * 0.1, vol=100.0, avg_price=10.0, hour=9, minute=30 + i)
            for i in range(3)
        ]
    if n == "SymbolTickChartCmd":
        return [{"minutes": 570, "price": 10.0, "vol": 100.0, "avg": 10.0, "momentum": 0.1}]
    if n == "MacChartSamplingCmd":
        return [99.0, 98.0]
    if n == "MacSymbolInfoCmd":
        return SymbolSnapshot(
            market=market,
            code=code,
            name="浦发银行",
            date=20261127,
            time=930,
            activity=1,
            pre_close=9.8,
            open=9.9,
            high=10.2,
            low=9.7,
            close=10.0,
            vol=1000.0,
            amount=1_000_000.0,
            turnover=1.0,
            avg_price=10.0,
        )
    if n == "MacAuctionCmd":
        return [AuctionItem(time="09:25:00", price=10.0, matched=100, unmatched=0)]
    if n == "MacCapitalFlowCmd":
        return CapitalFlow(
            market=market,
            code=code,
            main_buy=10.0,
            main_sell=5.0,
            retail_buy=2.0,
            retail_sell=1.0,
            buy5=3.0,
            sell5=2.0,
            big5=4.0,
            mid5=1.0,
        )
    if n == "GetXdxrInfoCmd":
        return [
            XdxrRecord(
                market=market, code=code, year=2025, month=6, day=1, category=1, name="除权除息"
            )
        ]
    if n == "GetFinanceInfoCmd":
        return FinanceRecord(market=market, code=code, zong_guben=100000.0)
    if n == "GetCompanyInfoCategoryCmd":
        return [_F10Cat()]
    if n == "GetCompanyInfoContentCmd":
        return "公司资料正文内容"
    if n == "MacUnusualCmd":
        return [
            UnusualItem(
                market=market,
                code="600000",
                name="浦发银行",
                type=1,
                desc="大笔买入",
                value=100.0,
                time="09:31:00",
            )
        ]
    if n == "MacServerInfoCmd":
        return ServerInfo(date=20261127, last_trade_date=20261126, sessions=[(570, 690)])
    if n == "MacKlineOffsetCmd":
        return (2000, 100)
    if n == "MacBoardListCmd":
        return [
            BoardInfo(
                market=1, code="881001", name="银行", price=110.0, rise_speed=0.1, pre_close=100.0
            )
        ]
    if n == "MacBelongBoardCmd":
        return [
            BelongBoard(
                market=market, board_code="881001", board_name="银行", close=110.0, pre_close=100.0
            )
        ]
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
        return [
            {"market": 31, "code": "00700", "name": "腾讯控股", "desc": "港股"},
            {"market": 74, "code": "AAPL", "name": "苹果", "desc": "美股"},
        ]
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
def rpc_mods():
    srv_mod = _load_module("rpc_server", _ROOT / "examples" / "rpc_server.py")
    cli_mod = _load_module("rpc_client", _ROOT / "examples" / "rpc_client.py")
    return srv_mod, cli_mod


@pytest.fixture(scope="module")
def rpc_endpoint(rpc_mods):
    srv_mod, _ = rpc_mods
    ready = threading.Event()
    holder: dict[str, object] = {}

    async def _serve():
        with (
            mock.patch("pytdxdata.api.get_standard_hosts", return_value=["s1"]),
            mock.patch("pytdxdata.api.get_mac_hosts", return_value=["m1"]),
            mock.patch("pytdxdata.api.get_ex_hosts", return_value=["e1"]),
            mock.patch("pytdxdata.pool.pool.TdxConnection", new=_MockConn),
            mock.patch("pytdxdata.pool.ex_pool.ExTdxConnection", new=_MockConn),
            mock.patch("pytdxdata.pool.pool.schedule_probe", return_value=None),
            mock.patch.object(srv_mod, "TdxConnection", new=_MockConn),
            mock.patch.object(srv_mod, "ExTdxConnection", new=_MockConn),
        ):
            server = srv_mod.TdxRpcServer("127.0.0.1", 0, cache_dir=None, pool_min=1, pool_max=2)
            async with server:
                stop_ev = asyncio.Event()
                holder["port"] = server.bound_port
                holder["loop"] = asyncio.get_running_loop()
                holder["stop"] = stop_ev
                ready.set()
                serve_task = asyncio.create_task(server.serve_forever())
                await stop_ev.wait()
                serve_task.cancel()
                try:
                    await serve_task
                except asyncio.CancelledError:
                    pass

    t = threading.Thread(target=lambda: asyncio.run(_serve()), daemon=True)
    t.start()
    assert ready.wait(timeout=10), "RPC server failed to start"
    try:
        yield ("127.0.0.1", str(holder["port"]))
    finally:
        loop = holder["loop"]
        stop_ev = holder["stop"]
        assert isinstance(loop, asyncio.AbstractEventLoop)
        assert isinstance(stop_ev, asyncio.Event)
        loop.call_soon_threadsafe(stop_ev.set)
        t.join(timeout=5)


def test_python38_client_compatibility():
    """静态检查 rpc_client.py 不含 Python 3.9+ 运行时语法或三方依赖。"""
    src = (_ROOT / "examples" / "rpc_client.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    # 必须带 future annotations，保证运行在 Python 3.8.5 时注解不会在运行时求值
    assert "from __future__ import annotations" in src
    # 检查无 Python 3.10+ match 语句
    for node in ast.walk(tree):
        if hasattr(ast, "Match") and isinstance(node, ast.Match):
            raise AssertionError("rpc_client.py 不得使用 Python 3.10+ match 语句")
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("pytdxdata"):
            raise AssertionError("rpc_client.py 不得导入 pytdxdata，必须零三方依赖")
        if isinstance(node, ast.Attribute) and node.attr in ("removeprefix", "removesuffix"):
            raise AssertionError("rpc_client.py 不得使用 Python 3.9+ str.removeprefix/suffix")


def test_rpc_client_import_styles_and_health(rpc_mods, rpc_endpoint):
    _, cli_mod = rpc_mods
    host, port = rpc_endpoint

    # 1) 字符串端口 + 上下文管理
    with cli_mod.RpcClient(host, port) as tdx:
        h = tdx.ping()
        assert h.status == "ok" and h["version"] == "1.0.0"
        assert "get_bars" in tdx.methods()
        nat = tdx.native_info()
        assert "has_native" in nat and "parquet_schema_version" in nat
        fd = tdx.field_dictionary(name="close")
        assert fd.name == "close"

    # 2) 直接调用模块对象 `import RpcClient; tdx = RpcClient(host, port)` 风格
    tdx2 = cli_mod(host, port)
    try:
        assert tdx2.health().status == "ok"
    finally:
        tdx2.close()


def test_rpc_all_tdxdata_methods(rpc_mods, rpc_endpoint, tmp_path, monkeypatch):
    _, cli_mod = rpc_mods
    host, port = rpc_endpoint
    monkeypatch.setenv("PYPYTDX_DATA_CACHE_DIR", str(tmp_path))

    with cli_mod.RpcClient(host, port) as tdx:
        # 清单 & 小数位
        uni = tdx.get_universe("sz")
        assert uni and uni[0].code == "600000" and uni[0].name == "测试"
        uni_fast = tdx.get_universe("sz", full_names=False)
        assert uni_fast and uni_fast[0].name == "浦发银行"
        st_dp = tdx.decimal_point_status()
        assert "source" in st_dp
        sync_dp = tdx.sync_decimal_points(["sh", "sz"])
        assert "prefixes" in sync_dp

        # 报价 / 快照 / 竞价 / 资金流
        quotes = tdx.get_quotes(["sh600000", "sz000001", "hk00700"])
        assert len(quotes) == 3 and quotes[0].symbol == "sh600000"
        qf = tdx.get_quotes("sh600000", fields=[0x00, 0x04, 0x38], pipeline=False)
        assert qf[0].name == "测试"
        assert tdx.get_snapshot("sh600000")[0].name == "浦发银行"
        assert len(tdx.get_auction("sh600000")) == 1
        assert tdx.get_capital_flow("sh600000")[0].main_buy == 10.0

        # K线（字符串/枚举/datetime 区间）& 指标
        bars = tdx.get_bars("sh600000", period="day", count=5, adjust="qfq")
        assert len(bars) == 5 and bars[0].close == bars[0]["close"]
        bars_dt = tdx.get_bars(
            ["sh600000", "sz000001"],
            period=cli_mod.KlinePeriod.DAY,
            start_date=datetime.datetime.fromisoformat("2026-11-20"),
            end_date=datetime.datetime.fromisoformat("2026-11-27"),
            pipeline=1,
        )
        assert isinstance(bars_dt, list) and bars_dt
        inds = tdx.get_indicators(
            "sh600000", ["MACD", "MA"], count=5, params={"MA": {"period": 3}}
        )
        assert len(inds) == 1 and "DIF" in inds[0].indicators

        # 逐笔 & 分时
        ticks = tdx.get_ticks("sh600000", date=20261127, count=10)
        assert ticks and ticks[0].trade_count == 3
        mins = tdx.get_minutes(["sh600000", "hk00700"], sampling=True)
        assert [m.price for m in mins] == [10.0, 10.1, 10.2, 99.0, 98.0]

        # 基本面
        xdxr = tdx.get_xdxr("sh600000")
        assert xdxr[0].date == "2025-06-01"
        fin = tdx.get_finance("sh600000")
        assert fin[0].zong_guben == 100000.0
        up, down = tdx.get_price_limits("sz000001", pre_close=10.0)
        assert (up, down) == (11.0, 9.0)
        up2, _ = tdx.get_price_limits("sz000001")
        assert up2 == 10.78
        cat = tdx.get_f10("sh600000")
        assert cat[0].filename == "600000.txt"
        assert tdx.get_f10("sh600000", section="600000.txt") == "公司资料正文内容"

        # 市场 / 板块 / 指数
        assert tdx.get_market_stat().up_count == 10
        assert len(tdx.get_unusual("all", count=10)) >= 1
        assert tdx.get_server_info().date == 20261127
        assert tdx.get_kline_offset() == (2000, 100)
        assert len(tdx.get_boards("industry")) >= 1
        assert len(tdx.get_board_members("881001", count=5, fields=[0x04])) >= 1
        assert len(tdx.get_board_of("sz000001")) >= 1
        assert tdx.get_board_summary("881001").member_count >= 1
        assert len(tdx.get_board_ranking("industry", top_n=5)) >= 1
        assert len(tdx.get_board_change_ranking("industry", days=5, top_n=5)) >= 1
        assert len(tdx.get_index_members("000016")) >= 1
        st = tdx.get_index_trade_stats("000016", cumulative=True)
        assert st.index == "sh000016" and st.cumulative
        multi = tdx.get_index_trade_stats_multi("000016", [20261126, None])
        assert len(multi) == 2

        # 服务器文件
        raw_cfg = tdx.get_file("tdxhy.cfg")
        assert isinstance(raw_cfg, bytes) and b"600000" in raw_cfg
        assert tdx.get_block_parsed("block_zs.dat")[0].name == "银行"
        assert "600000" in tdx.get_industry_map()
        assert tdx.get_financial_file_infos()[0].filename == "gpcw20260331.zip"
        assert tdx.get_financial_records_parsed("gpcw20260331.zip")[0].code == "600000"


def test_rpc_exports_frames_raw_and_errors(rpc_mods, rpc_endpoint, tmp_path):
    _, cli_mod = rpc_mods
    host, port = rpc_endpoint

    with cli_mod.RpcClient(host, port) as tdx:
        # 1) Rust 原生导出报价 Parquet（写到客户端本地）
        quotes = tdx.get_quotes(["sh600000", "sz000001"])
        out_pq = tmp_path / "client_quotes.parquet"
        saved = tdx.to_parquet(quotes, out_pq)
        assert Path(saved).read_bytes()[:4] == b"PAR1"

        blob = tdx.export_quotes_parquet("sh600000")
        assert isinstance(blob, bytes) and blob[:4] == b"PAR1"

        # 2) DataFrame 列计划（polars & pandas）
        fr = tdx.frames_kline("sh600000", count=3, backend="polars")
        assert fr.row_count == 3 and isinstance(fr.rows[0].datetime, datetime.datetime)
        fr_pd = tdx.to_frame_dicts(quotes, backend="pandas")
        assert fr_pd.backend == "pandas" and fr_pd.row_count == 2

        # 3) raw 41 命令直通代理
        cmds = tdx.raw.commands()
        assert len(cmds) == 41
        rq = tdx.raw.get_security_quotes(stocks=[(1, "600000")])
        assert rq[0].code == "600000"
        assert tdx.raw.mac_server_info().date == 20261127

        # 4) 断线自动重连
        tdx._sock.close()
        assert tdx.ping().status == "ok"

        # 5) 服务端异常映射为 RpcRemoteError
        with pytest.raises(cli_mod.RpcRemoteError, match="ValueError"):
            tdx.get_bars("xx999")
        with pytest.raises(cli_mod.RpcRemoteError, match="ValueError"):
            tdx.call("no_such_method")


def test_rpc_ddb_get_bars(rpc_mods, rpc_endpoint, monkeypatch):
    import pandas as pd

    srv_mod, cli_mod = rpc_mods
    host, port = rpc_endpoint
    captured = []

    def fake_ddb_get_bars(symbols, period, **kwargs):
        captured.append((symbols, period, kwargs))
        if symbols == "xx999":
            raise ValueError("无法识别标的: xx999")
        if period.name == "MIN_5":
            return pd.DataFrame([
                {
                    "symbol": "sz000001",
                    "code": "000001",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.9,
                    "close": 10.1,
                    "vol": 1000.0,
                    "amount": float("nan"),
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
                "amount": 50000.0,
                "trading_date": pd.Timestamp("2026-11-27"),
            }
        ])

    monkeypatch.setattr(srv_mod, "ddb_get_bars", fake_ddb_get_bars)

    with cli_mod.RpcClient(host, port) as tdx:
        assert "ddb_get_bars" in tdx.methods()
        rows = tdx.ddb_get_bars(
            "sz000001",
            period="day",
            start=2,
            count=10,
            adjust="qfq",
            fq_mode="ratio",
            round_digits=2,
        )
        assert len(rows) == 1
        assert rows[0].symbol == "sz000001"
        assert rows[0]["trading_date"] == "2026-11-27"
        assert rows[0].close == 10.25
        assert captured[0][0] == "sz000001"
        assert captured[0][2]["start"] == 2
        assert captured[0][2]["count"] == 10
        assert captured[0][2]["adjust"] == srv_mod.Adjust.QFQ
        assert captured[0][2]["fq_mode"] == "ratio"
        assert captured[0][2]["round_digits"] == 2

        min_rows = tdx.ddb_get_bars(
            ["sz000001", "sh600000"],
            period="min_5",
            start_date=datetime.datetime.fromisoformat("2026-11-20"),
            end_date=datetime.datetime.fromisoformat("2026-11-27"),
        )
        assert min_rows[0].datetime == "2026-11-27 14:55:00"
        assert min_rows[0].amount is None
        assert captured[1][0] == ["sz000001", "sh600000"]
        assert captured[1][2]["start_date"] == datetime.datetime.fromisoformat("2026-11-20")
        assert captured[1][2]["end_date"] == datetime.datetime.fromisoformat("2026-11-27")

        with pytest.raises(cli_mod.RpcRemoteError, match="ValueError"):
            tdx.ddb_get_bars("xx999")


def test_rpc_ddb_get_universe(rpc_mods, rpc_endpoint, monkeypatch):
    import pandas as pd

    srv_mod, cli_mod = rpc_mods
    host, port = rpc_endpoint
    captured = []

    def fake_ddb_get_universe(market=None, *, data_types=None, symbols=None, **kwargs):
        captured.append((market, data_types, symbols, kwargs))
        if market == "foo":
            raise ValueError("未知市场: foo")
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
                "code": "159585",
                "name": "软件ETF富国",
                "volunit": 100,
                "decimal_point": 3,
                "pre_close": float("nan"),
                "symbol": "sz159585",
                "kind": "",
            },
        ])

    monkeypatch.setattr(srv_mod, "ddb_get_universe", fake_ddb_get_universe)

    with cli_mod.RpcClient(host, port) as tdx:
        assert "ddb_get_universe" in tdx.methods()
        rows = tdx.ddb_get_universe(["sh", "sz"], data_types=["stock", "etf"])
        assert len(rows) == 2
        assert rows[0].symbol == "sh600000"
        assert rows[0].name == "浦发银行"
        assert rows[1].pre_close is None
        assert captured[0][0] == ["sh", "sz"]
        assert captured[0][1] == ["stock", "etf"]
        assert captured[0][2] is None

        sym_rows = tdx.ddb_get_universe(symbols="sz159585")
        assert len(sym_rows) == 2
        assert captured[1][0] is None
        assert captured[1][2] == "sz159585"

        with pytest.raises(cli_mod.RpcRemoteError, match="ValueError"):
            tdx.ddb_get_universe("foo")


def test_rpc_ddb_extra_methods(rpc_mods, rpc_endpoint, monkeypatch):
    import pandas as pd

    srv_mod, cli_mod = rpc_mods
    host, port = rpc_endpoint

    monkeypatch.setattr(
        srv_mod,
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
    monkeypatch.setattr(
        srv_mod,
        "ddb_get_capital_flow",
        lambda *a, **kw: pd.DataFrame([
            {"symbol": "sz000001", "code": "000001", "main_buy": 999.0, "trading_date": pd.Timestamp("2026-12-08")}
        ]),
    )

    with cli_mod.RpcClient(host, port) as tdx:
        assert "ddb_get_ticks" in tdx.methods()
        assert "ddb_sync" in tdx.methods()
        rep = tdx.ddb_get_financial_reports("sz000001")
        assert rep[0].report_date == "2026-09-30"
        assert rep[0].fields == [1.25, 2.5]
        cf = tdx.ddb_get_capital_flow("sz000001")
        assert cf[0].main_buy == 999.0
        with pytest.raises(cli_mod.RpcRemoteError, match="ValueError"):
            tdx.ddb_sync("no_such_dataset")
