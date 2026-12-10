# `tdx_ddb` — pytdxdata -> DolphinDB 数据下载与持久化

用于将 `pytdxdata` 获取的行情数据建库建表并保存到 DolphinDB 分布式数据库中。当前包含以下模块与能力：

1. **建库建表 (`schema.py`)**
2. **代码表同步与读取 (`save_universe` / `get_universe` / `load_universe`)**
3. **跨市场 K 线全量 / 增量同步 (`save_history_bar`，含 `fut_<period>` 与 `normalize_vol`)**
4. **除权除息与股本变动同步 (`save_xdxr` / `load_xdxr`)**
5. **本地库表前/后复权与跨市场读取 (`get_bars` / `apply_xdxr_adjust`)**
6. **扩展行情与微观结构数据集 (`market_data.py`：`ticks`/`auction`/`minutes`/`capital_flow`/`daily_snapshot`/`unusual`/`index_trade_stats`)**
7. **基本面与板块/指数结构历史 (`fundamentals.py`：`finance_snapshot`/`financial_reports`/`industry_history`/`block_members`/`boards`/`index_members`)**
8. **每日收盘后自动增量调度 (`scheduler.py` / `Scheduler` / `sync_after_close`)**

---

## 1. DolphinDB 库表设计

默认连接参数与 `notebook/save_history_bar.ipynb` 一致（可通过 `DdbConfig` 或环境变量 `TDX_DDB_*` 覆盖）：

- `host = "192.168.50.11"`、`port = 8848`、`user = "admin"`、`password = "123456"`

| 用途 | 数据库路径 | 存储引擎 | 分区方案 | 表名 | 排序键 / 去重 / 覆盖策略 |
| --- | --- | --- | --- | --- | --- |
| 标的清单 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `market` | `universe` | 写入前按 `market` 删除后覆盖 |
| 除权除息/股本 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `symbol` | `xdxr` | 写入前按成功 `symbol` 删除后覆盖 |
| 财务快照历史 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `symbol` | `finance_snapshot` | 写入前按 `symbol + trading_date` 覆盖 |
| 专业财报 (`gpcw`) | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `symbol` | `financial_reports` | 写入前按 `report_date` 覆盖，`fields_json` 存全量指标 |
| 财报文件清单 | `dfs://tdx_meta` | `OLAP` | `HASH([STRING, 4])` on `filename` | `financial_files` | 按 `hash` MD5 增量对比并跳过 `< 512B` 空包 |
| 行业分类历史 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `symbol` | `industry_history` | 按 `trading_date` 覆盖，记录每日通达信/申万行业 |
| 板块成分历史 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `board_name` | `block_members` | 按 `trading_date` 覆盖（`block_zs`/`gn`/`fg`） |
| 板块行情历史 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `kind` | `boards` | 按 `trading_date` 覆盖（`industry`/`concept`/`style`） |
| 指数成分股历史 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `index_symbol` | `index_members` | 按 `index_symbol + trading_date` 覆盖（防幸存者偏差） |
| 日线及更长周期 | `dfs://tdx_day` | `TSDB` | `RANGE(1985..2065 年)` on `trading_date` | `day`, `week`, `month`, `season`, `year`, `year_alt`；衍生品 `fut_<period>` | `symbol, trading_date` (`keepDuplicates=LAST`) |
| 资金流 / 特征快照 | `dfs://tdx_day` | `TSDB` | `RANGE(1985..2065 年)` on `trading_date` | `capital_flow`, `daily_snapshot` | `symbol, trading_date` (`keepDuplicates=LAST`) |
| 市场异动事件 | `dfs://tdx_day` | `TSDB` | `RANGE(1985..2065 年)` on `trading_date` | `unusual_events` | `symbol, datetime` (`keepDuplicates=ALL`) |
| 分钟级周期 | `dfs://tdx_min` | `TSDB` | `COMPO(VALUE 月 2005.01M..2050.01M, HASH [SYMBOL, 20])` | `min_1`..`min_60`；衍生品 `fut_min_*` | `symbol, datetime` (`keepDuplicates=LAST`) |
| 分时 / 指数统计 | `dfs://tdx_min` | `TSDB` | `COMPO(VALUE 月 2005.01M..2050.01M, HASH [SYMBOL, 20])` | `minutes`, `index_trade_stats` | `symbol, datetime` (`keepDuplicates=LAST`) |
| 逐笔 / 集合竞价 | `dfs://tdx_tick` | `TSDB` | `COMPO(VALUE 日 2020.01.01..2035.01.01, HASH [SYMBOL, 20])` | `ticks`, `auction` | `symbol, datetime` (`keepDuplicates=ALL`) |

### 表字段说明

- `universe`：`['market', 'code', 'name', 'volunit', 'decimal_point', 'pre_close', 'symbol', 'kind']`
  - 其中 `market` 已转换为 `'sh'`、`'sz'`、`'bj'`、`'hk'`、`'us'`、`'cffex'` 等易读字符串。
- `xdxr`：`['symbol', 'code', 'date', 'category', 'name', 'fenhong', 'peigujia', 'songzhuangu', 'peigu', 'suogu', 'xingquanjia', 'fenshu', 'panqian_liutong', 'qian_zongguben', 'panhou_liutong', 'hou_zongguben']`
  - 统一宽表对齐 1~14 类事件，`date` 为 `DATE` 类型；按 `symbol` 覆盖写入可安全保留同日多类别事件。
- 日线及以上 (`day`..`year_alt`) / 分钟级 (`min_1`..`min_60`)：
  - 普通股票/指数/ETF/港美股：`['symbol', 'code', 'open', 'high', 'low', 'close', 'vol', 'amount', 'trading_date']`（分钟级多 `datetime` 列）。
  - 期货与期权衍生品 (`fut_<period>`)：额外包含 `settle`（结算价）与 `position`（持仓量）两列；写入和 `get_bars` 读取时按 `is_derivative_symbol` 自动路由。
- 扩展行情与基本面表关键列：
  - `ticks`：`['symbol', 'code', 'price', 'vol', 'trade_count', 'bs_flag', 'trade_count_available', 'zengcang', 'momentum', 'time', 'datetime', 'trading_date']`
  - `auction`：`['symbol', 'code', 'time', 'price', 'matched', 'unmatched', 'datetime', 'trading_date']`
  - `minutes`：`['symbol', 'code', 'price', 'vol', 'avg_price', 'momentum', 'datetime', 'trading_date']`
  - `capital_flow`：`['symbol', 'code', 'main_buy', 'main_sell', 'retail_buy', 'retail_sell', 'buy5', 'sell5', 'big5', 'mid5', 'trading_date']`
  - `daily_snapshot`：`['symbol', 'code', 'name', 'date_int', 'time_int', 'activity', 'pre_close', 'open', 'high', 'low', 'close', 'vol', 'amount', 'turnover', 'avg_price', 'trading_date']`
  - `unusual_events`：`['symbol', 'market', 'code', 'name', 'event_type', 'desc', 'value', 'time', 'datetime', 'trading_date']`
  - `index_trade_stats`：`['symbol', 'time', 'volume', 'trade_count', 'amount', 'member_count', 'active_members', 'trade_count_members', 'datetime', 'trading_date']`
  - `finance_snapshot`：`['symbol', 'code', 'trading_date', 'updated_date', 'ipo_date', ...]`（38 列通达信财务快照，含股本、资产、现金流与盈利指标）
  - `financial_reports`：`['symbol', 'market', 'code', 'report_date', 'field_count', 'fields_json']`（搭配 `financial_files` 记录文件名、MD5 `hash` 与文件大小）
  - `industry_history`：`['symbol', 'code', 'tdx_industry', 'sw_industry', 'trading_date']`
  - `block_members`：`['board_name', 'category', 'code', 'symbol', 'trading_date']`
  - `boards`：`['symbol', 'market', 'code', 'name', 'kind', 'price', 'rise_speed', 'pre_close', ..., 'trading_date']`
  - `index_members`：`['index_symbol', 'index_code', 'symbol', 'code', 'name', 'price', 'pre_close', 'trading_date']`

---

## 2. Python 使用示例

```python
from tdx_ddb import (
    DdbConfig,
    create_tables,
    get_auction,
    get_bars,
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
    get_universe,
    get_unusual,
    load_xdxr,
    save_auction,
    save_block_members,
    save_boards,
    save_capital_flow,
    save_daily_snapshot,
    save_finance_snapshot,
    save_financial_reports,
    save_history_bar,
    save_index_members,
    save_index_trade_stats,
    save_industry_history,
    save_minutes,
    save_ticks,
    save_universe,
    save_unusual,
    save_xdxr,
)

cfg = DdbConfig(host="192.168.50.11", port=8848, user="admin", password="123456")

# 1. 初始化建表（幂等；include_futures=True 建衍生品 fut_* 表，include_extra=True 建全部 14 张扩展表）
create_tables(cfg, include_futures=True, include_extra=True)

# 2. 下载并保存跨市场代码表，或直接从 DolphinDB 读取已保存清单（支持 sh/sz/hk/us/cffex 与 stock/index/etf）
save_universe(["sh", "sz", "hk", "us", "cffex"], config=cfg)
df_etf = get_universe("etf", config=cfg)
df_sh_stock = get_universe(["sh", "stock"], config=cfg)

# 3. 下载并保存 K 线：
# 3.1 自定义代码 / 指数 / 全市场 A 股日线与分钟线
save_history_bar(["other"], ["day"], other_codes=["880823"], mode="all", config=cfg)
save_history_bar(["index", "other"], ["day", "min_1"], config=cfg)
save_history_bar(["stock", "etf"], ["day", "min_5"], mode="all", config=cfg)

# 3.2 跨市场（港/美/期货）K 线同步与读取：
#     - 衍生品 (cffex:IFL0) 自动写入 fut_<period> 并保留 settle/position
#     - normalize_vol=True 自动将港股主板/基金/港股通手数 ×100、可转债 ×10 折算为股/张
save_history_bar(
    periods=["day", "min_5"],
    symbols=["hk00700", "usAAPL", "cffex:IFL0"],
    normalize_vol=True,
    config=cfg,
)
# 或按整个扩展市场批量拉取（markets=["hk", "us"]）
save_history_bar(periods=["day"], markets=["hk", "us"], normalize_vol=True, config=cfg)

# 4. 下载并保存 A 股除权除息 / 股本变动（默认 stock + etf；扩展市场自动跳过）
save_xdxr(config=cfg)
df_xdxr = load_xdxr("sz000001", category=1, config=cfg)

# 5. 从 DolphinDB 读取不复权/复权或跨市场 K 线（无需再联网通达信）
df_qfq = get_bars("sz000001", "day", count=800, adjust="qfq", round_digits=2, config=cfg)
df_hfq = get_bars(["sz000001", "sh600000"], "day", start_date="2024-01-01", adjust="hfq", config=cfg)
df_ratio = get_bars("sz000001", "min_5", count=500, adjust="qfq", fq_mode="ratio", config=cfg)
df_hk = get_bars("hk00700", "day", count=30, normalize_vol=True, config=cfg)
df_fut = get_bars("cffex:IFL0", "day", count=30, config=cfg)  # 自动读 fut_day，含 settle / position

# 6. Tier 1 行情与微观结构数据集同步与查询
save_ticks(symbols=["sz000001", "hk00700"], normalize_vol=True, config=cfg)
df_ticks = get_ticks("hk00700", start_date="2026-12-01", normalize_vol=True, limit=200, config=cfg)

save_auction(symbols=["sz000001", "sh600000"], config=cfg)
df_auction = get_auction("sz000001", limit=100, config=cfg)

save_minutes(symbols=["sh600000"], config=cfg)
df_minutes = get_minutes("sh600000", limit=240, config=cfg)

save_capital_flow(symbols=["sz000001", "sh600000"], config=cfg)
df_flow = get_capital_flow(["sz000001", "sh600000"], limit=30, config=cfg)

save_daily_snapshot(symbols=["sz000001", "sh600000"], config=cfg)
df_snap = get_daily_snapshot("sz000001", limit=30, config=cfg)

save_unusual(market="all", config=cfg)
df_unusual = get_unusual(limit=50, config=cfg)

save_index_trade_stats(indexes=["sh000016"], config=cfg)
df_idx_stats = get_index_trade_stats("sh000016", limit=240, config=cfg)

# 7. Tier 2 基本面与行业/板块/指数结构历史同步与查询
save_finance_snapshot(symbols=["sz000001", "sh600000"], config=cfg)
df_fin = get_finance_snapshot("sz000001", limit=10, config=cfg)

# 首次全量或按最新 N 期同步 gpcw，再按 MD5 增量对比（自动跳过 < 512B 空占位包）
save_financial_reports(limit_files=4, config=cfg)
df_gpcw = get_financial_reports("000001", report_date="2026-09-30", parse_fields=True, config=cfg)

save_industry_history(config=cfg)
df_ind = get_industry_history(["sz000001", "sh600000"], limit=20, config=cfg)

save_block_members(config=cfg)
df_blk = get_block_members(board="半导体", limit=50, config=cfg)

save_boards(kinds=("industry", "concept", "style"), config=cfg)
df_boards = get_boards(kind="industry", limit=50, config=cfg)

save_index_members(indexes=["sh000016", "sh000300"], config=cfg)
df_idx_members = get_index_members("sh000016", limit=50, config=cfg)
```

> 若在 Jupyter Notebook 异步函数内调用，可直接使用对应的 `await async_save_*` 接口（`async_save_universe`、`async_save_history_bar`、`async_save_xdxr`、`async_save_ticks`、`async_save_auction`、`async_save_minutes`、`async_save_capital_flow`、`async_save_daily_snapshot`、`async_save_unusual`、`async_save_index_trade_stats`、`async_save_finance_snapshot`、`async_save_financial_reports`、`async_save_industry_history`、`async_save_block_members`、`async_save_boards`、`async_save_index_members`）；纯数据库读取（`get_*` / `load_*`）直接同步调用即可。

---

## 3. 命令行用法

```bash
# 手动激活虚拟环境
source /Users/nuc8/my/project/github/stock/pytdxdata/pytdxdata/.venv/bin/activate
# 或免激活直接通过 uv 运行
# uv run python -m tdx_ddb init

# 建表（同时创建衍生品 fut_* 表及全部 14 张扩展行情/基本面表）
python -m tdx_ddb init --include-futures --include-extra

# 同步跨市场代码表（默认 sh sz；支持扩展市场如 hk us cffex 或 all）
python -m tdx_ddb -v universe --markets sh sz hk us cffex

# 增量下载指数和自定义代码的日线、1 分钟线（默认显示进度条与总耗时）
python -m tdx_ddb -v bars --types index other --periods day min_1

# 跨市场 K 线拉取（--markets 按市场批量，--symbols 显式指定，--normalize-vol 统一港股/可转债单位）
python -m tdx_ddb -v bars --symbols hk00700 usAAPL cffex:IFL0 --periods day min_5 --normalize-vol
python -m tdx_ddb -v bars --markets hk us --periods day --normalize-vol

# 全量1 分钟线
python -m tdx_ddb -v bars --types index other --periods min_1 --mode all
python -m tdx_ddb -v bars --types etf --periods min_1 --mode all
python -m tdx_ddb -v bars --types stock --periods min_1 --mode all

# 全量5 分钟线
python -m tdx_ddb -v bars --types index other --periods min_5 --mode all
python -m tdx_ddb -v bars --types etf --periods min_5 --mode all
python -m tdx_ddb -v bars --types stock --periods min_5 --mode all

# 全量15分钟线
python -m tdx_ddb -v bars --types index etf stock --periods min_15 --mode all

# 全量30分钟线
python -m tdx_ddb -v bars --types index etf stock --periods min_30 --mode all

# 下载保存 A 股（股票+ETF）除权除息历史
python -m tdx_ddb -v xdxr --types stock etf

# 仅更新指定代码
.venv/bin/python -m tdx_ddb xdxr --symbols sz000001 sh600000

# 全量下载指数日线
.venv/bin/python -m tdx_ddb -v bars --types index --periods day --mode all
.venv/bin/python -m tdx_ddb -v bars --types etf --periods day --mode all
.venv/bin/python -m tdx_ddb -v bars --types stock --periods day --mode all

# --- 扩展行情与基本面/板块子命令（共 13 个数据集）---
# 逐笔成交（--symbols/--types/--markets/--date/--normalize-vol）
python -m tdx_ddb -v ticks --symbols sz000001 hk00700 --normalize-vol
# 集合竞价明细 / 分时走势
python -m tdx_ddb -v auction --symbols sz000001 sh600000
python -m tdx_ddb -v minutes --symbols sh600000
# 资金流向 / 个股特征快照 / 财务快照
python -m tdx_ddb -v capital-flow --types stock
python -m tdx_ddb -v snapshot --types stock
python -m tdx_ddb -v finance --types stock
# 专业历史财报 gpcw（--limit-files 仅抓最新 N 期；--files 指定包名；--force 忽略 MD5 强制重刷）
python -m tdx_ddb -v financial-reports --limit-files 4
# 行业历史(tdxhy.cfg) / 板块成分(block_*.dat) / 板块行情 / 指数成分 / 市场异动 / 指数分钟笔数
python -m tdx_ddb -v industry
python -m tdx_ddb -v blocks
python -m tdx_ddb -v boards --kinds industry concept style
python -m tdx_ddb -v index-members --indexes sh000016 sh000300 sh000905 sh000852
python -m tdx_ddb -v unusual --market all
python -m tdx_ddb -v index-trade-stats --indexes sh000016 sh000300

# 非交互日志重定向场景可关闭进度条
python -m tdx_ddb --no-progress bars --types stock --periods day

# 启动每日收盘后自动增量调度器（默认启动先跑一次，之后工作日 15:35:00 依次执行：
# save_universe(sh/sz) -> save_history_bar(stock/index/etf, day/min_1/min_5/min_15/min_30) -> save_xdxr(stock/etf)）
python -m tdx_ddb.scheduler
# 追加推荐的轻量高价值 --extra 数据集（详见 3.3 节空间与耗时对比）
python -m tdx_ddb.scheduler --no-run-on-start --extra capital_flow daily_snapshot finance_snapshot financial_reports industry_history boards index_members block_members unusual_events
# 或同步全部 13 类扩展数据集（注意全市场 ticks/minutes 体积与耗时较大）
python -m tdx_ddb.scheduler --all-extra
# 仅等待定时触发，或按需自定义时间 / 仅单次执行（适合系统 cron）
python -m tdx_ddb.scheduler --no-run-on-start --time 15:45:00 --days 1 2 3 4 5
python -m tdx_ddb.scheduler --once
# 如需跳过除权除息，可加 --skip-xdxr
python -m tdx_ddb.scheduler --skip-xdxr
```

### 3.1 `880823` 与自定义 `other` 列表说明

- **沪市 `88` 板块指数（如 `880823` 微盘股）已包含在 `index` 中**：
  通达信沪市代码表包含 `88xxxx` 板块指数，`classify_universe()` 按 `SH_INDEX_PREFIXES = ("000", "88", "999")` 会将 **`sh880823`** 归入 `index`。因此 `python -m tdx_ddb.scheduler`（默认 `data_types=("stock", "index", "etf")`）会每天自动增量同步 `sh880823` 的 `day` / `min_1` / `min_5` / `min_15` / `min_30`。
  - **查询口径提示**：库内由 `index` 同步的标的代码为 **`sh880823`**，用 `get_bars("sh880823", ...)` 或 SQL 查询时请带 `sh` 前缀；裸 6 位 `"880823"` 会被 `parse_symbol` 保留为 `"880823"`（仅在通过 `other` 单独下载过裸代码时才有数据）。
- **单次 CLI（`python -m tdx_ddb`）支持 `--other` 参数**：
  `bars` 和 `xdxr` 子命令可直接用 `--types` 与 `--other` 指定自定义代码列表（不传 `--other` 时默认为 `["880823"]`）：
  ```bash
  # 增量下载 stock/index/etf/other（多个自定义代码以空格分隔）
  python -m tdx_ddb bars --types stock index etf other --other sh880823 bj920992 hk00700 --periods day min_1 min_5 min_15 min_30
  ```
- **调度器（`python -m tdx_ddb.scheduler`）自定义 `other` 需在代码中配置**：
  `tdx_ddb.scheduler` 命令行暂不提供 `--types` / `--other` 参数；如需把沪深代码表之外的自定义 `other` 列表纳入每日收盘后定时同步，请在 Python 脚本中组合 `Scheduler`（或用系统 `cron` 定时调用上面的 `python -m tdx_ddb bars`）：
  ```python
  import time
  from tdx_ddb import DdbConfig, Scheduler, create_tables, save_history_bar, save_universe, save_xdxr

  cfg = DdbConfig.from_env()

  def daily_job():
      create_tables(cfg)
      save_universe(["sh", "sz"], config=cfg)
      save_history_bar(
          data_types=["stock", "index", "etf", "other"],
          periods=["day", "min_1", "min_5", "min_15", "min_30"],
          mode="incremental",
          other_codes=["bj920992", "hk00700"],
          config=cfg,
      )
      save_xdxr(["stock", "etf"], config=cfg)

  go = Scheduler()
  go.addJob(daily_job, {1, 2, 3, 4, 5}, "15:45:00")
  go.start()
  while True:
      time.sleep(60)
  ```

### 3.2 通达信分钟线历史深度限制与增量积累

通达信在线行情服务器对分钟级 K 线有滚动历史深度上限（并非 `tdx_ddb` 截断，`FULL_MAX_BARS[MIN_1]` 已配置为 `200,000` 条）：

- **服务器单周期滚动保留窗口（约 `22,000 ~ 24,000` 根，不同服务器节点略差几天）**：
  - **`min_1`（每天 240 根）**：仅保留最近约 **93 ~ 98 个交易日**（约 4.5 ~ 5 个月，如当前只能回溯至 `2026-07-14` ~ `2026-07-21` 附近）。
  - **`min_5`（每天 48 根）**：约 **496 个交易日**（约 2 年）。
  - **`day` 及更长周期**：可一直回溯至标的上市日或指数基日（例如 `sh880823` 日线可回溯至 `2005-06-07`）。
- **为什么建议尽早建库并用 `scheduler` 持续增量**：
  DolphinDB 的 `dfs://tdx_min` 采用 TSDB 追加存储（`keepDuplicates=LAST`），每日增量同步只会把最新交易日追加进去而**不会删除已有历史**；长期坚持每日同步后，本地库中保存的 `min_1` / `min_5` 历史跨度会持续累积并突破通达信服务器的滚动窗口上限。
- **如需更早的 1 分钟历史**：需从通达信客户端本地盘后数据（`.lc1`）或第三方历史分钟数据源导入 `dfs://tdx_min` 的 `min_1` 表。

### 3.3 每日定时更新空间占用与 `--extra` 选型建议

`python -m tdx_ddb.scheduler` 默认每日同步代码表、K 线（`day`/`min_1`/`min_5`/`min_15`/`min_30`）与 `xdxr`。如要通过 `--extra` 追加扩展表，**全市场每日体积与不可回溯性**差异极大，选型建议如下：

| 推荐级别 | `--extra` 数据集 | 全市场每日增量 / 存储估算 | 采集耗时 | 选型理由 |
| --- | --- | --- | --- | --- |
| **强烈建议** | `capital_flow`、`daily_snapshot`、`finance_snapshot` | 合计约 1~3 MB/天（0.3~0.8 GB/年） | 约 10~30 秒 | 当日资金流与换手率/股本快照**过日即失**、无法事后补采 |
| **强烈建议** | `industry_history`、`boards`、`index_members`、`block_members`、`unusual_events` | 合计约 1~2 MB/天（< 0.5 GB/年） | < 10 秒 | 记录每日申万/概念行业映射与宽基成分历史，回测防幸存者偏差关键底座 |
| **强烈建议** | `financial_reports` | 首次全量（1994 至今）约数百 MB；平日 `0` 增量 | 平时 < 2 秒 | 基于 `financial_files` MD5 增量对比并跳过 `< 512B` 空包，非财报期不写盘 |
| **按需开启** | `auction` | 全市场约 10~30 MB/天（2~7 GB/年） | 较长 | 仅做早盘集合竞价试盘/异动策略时开启 |
| **按需开启** | `index_trade_stats` | 核心指数合计约 5~10 MB/天（1~2 GB/年） | 中等 | 仅在需要指数汇总成交笔数因子时开启 |
| **不建议全市场** | `minutes` | 全市场约 100~150 MB/天（25~35 GB/年） | 较长 | 与默认已同步的 `min_1` 高度重合；仅个别指标缺口时定点抓即可 |
| **不建议全市场** | `ticks` | **全市场约 0.5~2 GB/天（150~400 GB/年）** | **很长** | 5000+ 标的逐只并发耗时高；建议用 CLI `--symbols` 仅定点落盘核心宽基成分/转债/ETF |

**推荐实践（先一次初始化，再启用性价比每日定时组合）：**

```bash
# 1. 首次建表并回补全部历史 gpcw 财报（后续非财报日自动跳过）
python -m tdx_ddb init --include-futures --include-extra
python -m tdx_ddb financial-reports

# 2. 日常收盘定时调度开启 9 项高性价比扩展数据集（日增量仅数 MB）
python -m tdx_ddb.scheduler --extra \
  capital_flow daily_snapshot finance_snapshot financial_reports \
  industry_history boards index_members block_members unusual_events

# 3. 逐笔成交（ticks）按热点标的定点落盘，避免全市场写爆磁盘
python -m tdx_ddb ticks --symbols sh600519 sz000001 sh510300 hk00700 --normalize-vol
```

---

## 4. Docker 内使用方式

通过项目根目录的 [docker-compose.yml](../docker-compose.yml) 启动容器（容器名 `pytdxdata`，工作目录 `/app`，宿主机源码已实时挂载至 `/app`）：

```bash
docker compose up -d --build
```

### 4.1 在宿主机通过 `docker compose exec` 运行 CLI

```bash
# 建表（含衍生品 fut_* 与全部扩展表）
docker compose exec pytdxdata python -m tdx_ddb init --include-futures --include-extra

# 同步代码表
docker compose exec pytdxdata python -m tdx_ddb -v universe --markets sh sz hk us cffex

# 下载指数 / 股票 / ETF 日线（交互终端默认显示进度条）
docker compose exec pytdxdata python -m tdx_ddb -v bars --types index --periods day --mode all

# 同步除权除息 / 股本变动
docker compose exec pytdxdata python -m tdx_ddb -v xdxr --types stock etf

# 后台或重定向日志时可禁用进度条
docker compose exec -T pytdxdata python -m tdx_ddb --no-progress bars --types stock --periods day

# 容器内后台常驻每日收盘后自动增量调度（附带高性价比 --extra 扩展数据集）
docker compose exec -d pytdxdata python -m tdx_ddb.scheduler --no-run-on-start --time 15:35:00 --extra capital_flow daily_snapshot finance_snapshot financial_reports industry_history boards index_members block_members unusual_events
# 或在宿主机用 cron 触发容器单次同步
docker compose exec -T pytdxdata python -m tdx_ddb.scheduler --once
```

### 4.2 在容器内 JupyterLab 中使用

浏览器打开 `http://<宿主机IP>:16666/lab`（本机为 `http://192.168.50.184:16666/lab`，无密码）：

- **JupyterLab Terminal**：工作目录默认在 `/app`，已配置自动激活 `/opt/venv`，可直接执行 `python -m tdx_ddb ...`、`pip list`、`pip install`。
- **Jupyter Notebook**：因为 Notebook 运行在已有事件循环内，建议直接调用异步接口（传入 `DdbConfig.from_env()` 会自动继承容器环境变量）：

```python
from tdx_ddb import (
    DdbConfig,
    async_save_history_bar,
    async_save_universe,
    async_save_xdxr,
    create_tables,
    get_bars,
    get_universe,
)

cfg = DdbConfig.from_env()
create_tables(cfg)
await async_save_universe(["sh", "sz"], config=cfg)
await async_save_history_bar(["index"], ["day"], mode="all", config=cfg)
await async_save_xdxr(["stock", "etf"], config=cfg)

# 直接从 DolphinDB 读取标的清单与前复权 K 线（无需 await）
df_stock = get_universe("stock", config=cfg)
df_qfq = get_bars("sz000001", "day", count=800, adjust="qfq", round_digits=2, config=cfg)
```

### 4.3 DolphinDB 连接与缓存注意事项

- **默认连接配置**：[docker-compose.yml](../docker-compose.yml) 已设置 `TDX_DDB_HOST`（默认 `192.168.50.11`）、`TDX_DDB_PORT`（默认 `8848`）、`TDX_DDB_USER`（默认 `admin`）、`TDX_DDB_PASSWORD`（默认 `123456`），`DdbConfig()` 会优先读取这些环境变量，也可通过 `--host`、`--port`、`--user`、`--password` 临时覆盖：
  ```bash
  # 如果 DolphinDB 部署在宿主机本机，可使用 host.docker.internal
  TDX_DDB_HOST=host.docker.internal docker compose up -d
  # 或在单次命令中覆盖
  docker compose exec pytdxdata python -m tdx_ddb --host host.docker.internal --port 8848 init
  ```
- **Rust 原生扩展与缓存隔离**：容器内通过 `PYTDXDATA_NATIVE_SO=/opt/native/_core.abi3.so` 加载 Linux 版 Rust 扩展，不与宿主机 `.so` 冲突；`TDX_CACHE_DIR` 默认指向 Docker 独立命名卷 `/var/cache/pytdxdata/...`，避免与宿主机 `./tdx_cache` 发生 SQLite WAL 锁竞争。

### 4.4 通过 FastAPI / RPC 远程读写 `tdx_ddb` 全量数据集

[fastapi_server.py](../examples/fastapi_server.py) 与 [rpc_server.py](../examples/rpc_server.py) 已完整封装 `tdx_ddb` 的全部读取与同步写入接口（服务端自动通过 `DdbConfig.from_env()` 连接 DolphinDB 并复用长驻 `TdxData` 连接池），客户端无需安装 `dolphindb`（完整示例分别见 [FASTAPI_USAGE.md](../examples/FASTAPI_USAGE.md) 与 [RPC_USAGE.md](../examples/RPC_USAGE.md)）：

- **FastAPI HTTP（默认端口 `16667`）**：
  ```bash
  # 代码表与跨市场/复权 K 线
  curl -s "http://192.168.50.184:16667/ddb/universe?market=etf&limit=100"
  curl -s "http://192.168.50.184:16667/ddb/bars/sz000001?period=day&count=800&adjust=qfq&round_digits=2"
  curl -s "http://192.168.50.184:16667/ddb/bars/hk00700?period=day&count=30&normalize_vol=true"
  curl -s "http://192.168.50.184:16667/ddb/bars/cffex:IFL0?period=day&count=30"

  # 13 类扩展行情与基本面/板块查询接口
  curl -s "http://192.168.50.184:16667/ddb/ticks/sz000001?start_date=2026-12-01&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/auction?symbols=sz000001&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/minutes?symbols=sh600000&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/capital-flow?symbols=sz000001&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/snapshot?symbols=sz000001&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/finance?symbols=sz000001&limit=10"
  curl -s "http://192.168.50.184:16667/ddb/financial-reports?symbols=000001&report_date=2026-09-30&parse_fields=true"
  curl -s "http://192.168.50.184:16667/ddb/industry?symbols=sz000001&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/blocks?board=%E5%8D%8A%E5%AF%BC%E4%BD%93&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/boards?kind=industry&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/index-members?index=sh000016&limit=50"
  curl -s "http://192.168.50.184:16667/ddb/unusual?symbols=sz000001&limit=20"
  curl -s "http://192.168.50.184:16667/ddb/index-trade-stats?index=sh000016&limit=20"

  # 按需触发服务端拉取并写入 DolphinDB
  curl -s -X POST "http://192.168.50.184:16667/ddb/sync/capital_flow" -H "Content-Type: application/json" -d '{"symbols":["sz000001","sh600000"]}'
  ```
- **RPC 客户端（默认端口 `16668`，支持 Python 3.8.5+）**：
  ```python
  from rpc_client import RpcClient
  tdx = RpcClient("192.168.50.184", 16668)
  uni = tdx.ddb_get_universe("etf")
  bars = tdx.ddb_get_bars("sz000001", period="day", count=800, adjust="qfq", round_digits=2)
  hk_bars = tdx.ddb_get_bars("hk00700", period="day", count=10, normalize_vol=True)
  fut_bars = tdx.ddb_get_bars("cffex:IFL0", period="day", count=10)
  flow = tdx.ddb_get_capital_flow(["sz000001", "sh600000"], limit=10)
  gpcw = tdx.ddb_get_financial_reports("000001", report_date="2026-09-30", parse_fields=True)
  # 按需写库（同样提供 ddb_get_ticks / ddb_get_auction / ddb_get_minutes / ddb_get_daily_snapshot /
  # ddb_get_finance_snapshot / ddb_get_industry_history / ddb_get_block_members / ddb_get_boards /
  # ddb_get_index_members / ddb_get_unusual / ddb_get_index_trade_stats）
  sync_res = tdx.ddb_sync("capital_flow", symbols=["sz000001", "sh600000"])
  ```
