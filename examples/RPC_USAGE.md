# pytdxdata 1.0.0 RPC 服务端与客户端使用说明

本套 RPC 实现由以下两个文件组成，**均零三方依赖**：

- 服务端：[rpc_server.py](rpc_server.py)（基于 `pytdxdata 1.0.0` + `tdx_ddb` + Python 标准库 `asyncio`，运行在 Python ≥ 3.11 环境）
- 客户端：[rpc_client.py](rpc_client.py)（仅用 Python 标准库，**兼容 Python 3.8.5+**，可直接复制到低版本 Python 项目中独立使用）

---

## 1. 启动 RPC 服务端（Python 3.11+ 环境）

```bash
uv run python examples/rpc_server.py --host 0.0.0.0 --port 10088
```

常用参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--host` | `0.0.0.0` | 监听地址 |
| `--port` | `10088` | 监听端口 |
| `--cache-dir` | `./tdx_cache` | SQLite WAL 磁盘缓存目录（`--no-cache` 可关闭） |
| `--pool-min` / `--pool-max` | `4` / `16` | 上游连接池最小/最大连接数 |
| `--timeout` | `5.0` | 上游通达信连接超时（秒） |

---

## 2. 部署与使用 RPC 客户端（兼容 Python 3.8.5）

将 [rpc_client.py](rpc_client.py) 复制到你的 Python 3.8.5 项目中（无需安装 `pytdxdata` 或任何第三方库）：

- 方式 A（推荐）：保留文件名 `rpc_client.py`：
  ```python
  from rpc_client import RpcClient
  tdx = RpcClient('192.168.50.184', '10088')
  ```
- 方式 B：将文件重命名为 `RpcClient.py` 后直接模块调用：
  ```python
  import RpcClient
  tdx = RpcClient('192.168.50.184', '10088')
  ```

`port` 同时支持字符串 `'10088'` 和整数 `10088`；返回记录同时支持属性访问（`bar.close`）与字典下标访问（`bar["close"]`），并可直接传给 `pandas.DataFrame(...)`。

---

## 3. 调用示例（覆盖全部 1.0.0 接口）

```python
from datetime import datetime
from rpc_client import RpcClient, KlinePeriod, Adjust

# 方式1：直接实例化（内部惰性建连 + 断线自动重连）
tdx = RpcClient("192.168.50.184", "10088")

# 1) 健康检查 / 元信息 / 142 字段字典
print(tdx.ping())
print(tdx.native_info())
print(tdx.field_dictionary(name="close"))

# 2) 标的清单 & 权威小数位（默认 full_names=True 自动补全完整名称，如 软件ETF富国；full_names=False 可跳过补全）
universe_sz = tdx.get_universe("sz")
universe_sz_fast = tdx.get_universe("sz", full_names=False)
print(tdx.decimal_point_status())
print(tdx.sync_decimal_points(["sh", "sz"]))

# 3) 跨市场报价 / 快照 / 竞价 / 资金流
quotes = tdx.get_quotes(["sh600000", "sz000001", "hk00700", "usAAPL", "cffex:IFL0"])
quotes_fields = tdx.get_quotes("sh600000", fields=[0x00, 0x04, 0x38])
snaps = tdx.get_snapshot(["sh600000", "sz000001"])
auction = tdx.get_auction("sh600000")
flow = tdx.get_capital_flow("sh600000")

# 4) K 线（支持字符串或枚举周期、前/后复权、日期区间、多标的并发）
bars = tdx.get_bars("sh600000", period="day", count=30, adjust="qfq")
bars_multi = tdx.get_bars(
    ["sh600000", "hk00700"],
    period=KlinePeriod.DAY,
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 12, 5),
)

# 5) 技术指标
inds = tdx.get_indicators(
    "sh600000", ["MACD", "KDJ", "MA"], count=10, params={"MA": {"period": 10}}
)

# 6) 逐笔成交 & 分时（含缩略采样）
ticks = tdx.get_ticks("sh600000", date=20261204, count=100)
minutes = tdx.get_minutes("sh600000")
sampling = tdx.get_minutes(["sh600000", "hk00700"], sampling=True)

# 7) 基本面：除权 / 财务快照 / 涨跌停价 / F10
xdxr = tdx.get_xdxr("sh600000")
finance = tdx.get_finance("sh600000")
limit_up, limit_down = tdx.get_price_limits("sz000001")  # 缺省 pre_close 自动查报价
f10_cat = tdx.get_f10("sh600000")
f10_txt = tdx.get_f10("sh600000", section=f10_cat[0].filename)

# 8) 市场统计 / 异动 / 交易时段 / K线偏移
stat = tdx.get_market_stat()
unusual = tdx.get_unusual("all", count=20)
srv_info = tdx.get_server_info()
total_bars, returned = tdx.get_kline_offset()

# 9) 板块 & 指数成分成交汇总
boards = tdx.get_boards("industry")
members = tdx.get_board_members("881001", count=20, fields=[0x00, 0x04, 0x38])
belong = tdx.get_board_of("sz000001")
summary = tdx.get_board_summary("881001")
ranking = tdx.get_board_ranking("industry", top_n=10)
chg_ranking = tdx.get_board_change_ranking("industry", days=20, top_n=10)

idx_members = tdx.get_index_members("000300")
idx_stats = tdx.get_index_trade_stats("000016", cumulative=True)
idx_stats_multi = tdx.get_index_trade_stats_multi("000016", [20261204, None])

# 10) 服务器文件下载与解析
raw_cfg = tdx.get_file("tdxhy.cfg")  # 返回 bytes
blocks = tdx.get_block_parsed("block_gn.dat")
ind_map = tdx.get_industry_map()
print(ind_map["600000"].tdx_industry, ind_map["600000"].sw_industry)
fin_infos = tdx.get_financial_file_infos()
fin_recs = tdx.get_financial_records_parsed(fin_infos[-1].filename)

# 11) 1.0 导出 Parquet / Arrow / DataFrame 列计划（文件写到客户端本地）
tdx.to_parquet(quotes, "quotes.parquet")            # 服务端 Rust 原生写出，无需 pyarrow
tdx.export_quotes_parquet("sh600000", "sh600000.parquet")
frame_data = tdx.frames_kline("sh600000", count=10, backend="polars")

# 12) 1.0 raw 41 命令 1:1 直通
all_cmds = tdx.raw.commands()
raw_q = tdx.raw.get_security_quotes(stocks=[(1, "600000")])
raw_srv = tdx.raw.mac_server_info()

# 13) DolphinDB 本地全量数据集读取与按需落盘（封装 tdx_ddb，服务端通过 TDX_DDB_* 连接 DolphinDB）
ddb_uni = tdx.ddb_get_universe("etf")                     # market 直接支持 sz/sh/hk 与 stock/index/etf
ddb_uni_sh_stock = tdx.ddb_get_universe(["sh", "stock"])  # 支持市场与资产类别混传
ddb_qfq = tdx.ddb_get_bars("sz000001", period="day", count=800, adjust="qfq", round_digits=2)
ddb_min = tdx.ddb_get_bars(
    ["sz000001", "sh880823"],
    period="min_5",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 12, 5),
    adjust="hfq",
    fq_mode="ratio",
)
# 港股手数折算与衍生品 fut_<period>（含 settle 结算价 / position 持仓量）
ddb_hk = tdx.ddb_get_bars("hk00700", period="day", count=10, normalize_vol=True)
ddb_fut = tdx.ddb_get_bars("cffex:IFL0", period="day", count=10)

# 14) DolphinDB 扩展行情数据集读取（逐笔 / 竞价 / 分时 / 资金流 / 快照 / 异动 / 指数统计）
ddb_ticks = tdx.ddb_get_ticks(["sz000001", "hk00700"], start_date="2026-12-01", normalize_vol=True, limit=10)
ddb_auction = tdx.ddb_get_auction("sz000001", start_date="2026-12-01", limit=10)
ddb_minutes = tdx.ddb_get_minutes("sh600000", start_date="2026-12-01", limit=10)
ddb_flow = tdx.ddb_get_capital_flow(["sz000001", "sh600000"], start_date="2026-12-01", limit=10)
ddb_snap = tdx.ddb_get_daily_snapshot("sz000001", start_date="2026-12-01", limit=10)
ddb_unusual = tdx.ddb_get_unusual("sz000001", start_date="2026-12-01", limit=10)
ddb_idx_stats = tdx.ddb_get_index_trade_stats("sh000016", start_date="2026-12-01", limit=10)

# 15) DolphinDB 基本面 / 行业 / 板块 / 指数成分历史读取
ddb_fin = tdx.ddb_get_finance_snapshot("sz000001", limit=5)
ddb_gpcw = tdx.ddb_get_financial_reports("000001", report_date="2026-09-30", parse_fields=True, limit=2)
ddb_ind = tdx.ddb_get_industry_history(["sz000001", "sh600000"], limit=10)
ddb_blk = tdx.ddb_get_block_members(board="半导体", limit=10)
ddb_boards = tdx.ddb_get_boards(kind="industry", limit=10)
ddb_idx_members = tdx.ddb_get_index_members("sh000016", limit=50)

# 16) 按需触发拉取并写入 DolphinDB（复用到服务端长驻 TdxData 连接池）
sync_bars = tdx.ddb_sync("bars", symbols=["hk00700", "cffex:IFL0"], periods=["day"], normalize_vol=True)
sync_flow = tdx.ddb_sync("capital_flow", symbols=["sz000001", "sh600000"])
sync_gpcw = tdx.ddb_sync("financial_reports", limit_files=4)

tdx.close()
```

也支持 `with` 上下文管理器：

```python
with RpcClient("192.168.50.184", "10088") as tdx:
    bars = tdx.get_bars("sh600000", count=5)
```

---

## 4. 运行测试

```bash
uv run pytest tests/test_rpc.py -v
```
