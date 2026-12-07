# `tdx_ddb` — pytdxdata -> DolphinDB 数据下载与持久化

用于将 `pytdxdata` 获取的行情数据建库建表并保存到 DolphinDB 分布式数据库中。当前包含以下模块与能力：

1. **建库建表 (`schema.py`)**
2. **代码表同步与读取 (`save_universe` / `get_universe` / `load_universe`)**
3. **K 线全量 / 增量同步 (`save_history_bar`)**
4. **除权除息与股本变动同步 (`save_xdxr` / `load_xdxr`)**
5. **本地库表前/后复权读取 (`get_bars` / `apply_xdxr_adjust`)**
6. **每日收盘后自动增量调度 (`scheduler.py` / `Scheduler` / `sync_after_close`)**

---

## 1. DolphinDB 库表设计

默认连接参数与 `notebook/save_history_bar.ipynb` 一致（可通过 `DdbConfig` 或环境变量 `TDX_DDB_*` 覆盖）：

- `host = "192.168.50.11"`、`port = 8848`、`user = "admin"`、`password = "123456"`

| 用途 | 数据库路径 | 存储引擎 | 分区方案 | 表名 | 排序键 / 去重 |
| --- | --- | --- | --- | --- | --- |
| 标的清单 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `market` | `universe` | 写入前按 `market` 删除后覆盖 |
| 除权除息/股本 | `dfs://tdx_meta` | `OLAP` | `HASH([SYMBOL, 4])` on `symbol` | `xdxr` | 写入前按成功 `symbol` 删除后覆盖 |
| 日线及更长周期 | `dfs://tdx_day` | `TSDB` | `RANGE(1985..2065 年)` on `trading_date` | `day`, `week`, `month`, `season`, `year`, `year_alt` | `symbol, trading_date` (`keepDuplicates=LAST`) |
| 分钟级周期 | `dfs://tdx_min` | `TSDB` | `COMPO(VALUE 月 2005.01M..2050.01M, HASH [SYMBOL, 20])` | `min_1`, `min_3`, `min_5`, `min_15`, `min_30`, `min_60` | `symbol, datetime` (`keepDuplicates=LAST`) |

### 表字段说明

- `universe`：`['market', 'code', 'name', 'volunit', 'decimal_point', 'pre_close', 'symbol', 'kind']`
  - 其中 `market` 已转换为 `'sh'`、`'sz'`、`'bj'`、`'hk'`、`'us'` 等易读字符串。
- `xdxr`：`['symbol', 'code', 'date', 'category', 'name', 'fenhong', 'peigujia', 'songzhuangu', 'peigu', 'suogu', 'xingquanjia', 'fenshu', 'panqian_liutong', 'qian_zongguben', 'panhou_liutong', 'hou_zongguben']`
  - 统一宽表对齐 1~14 类事件，`date` 为 `DATE` 类型；按 `symbol` 覆盖写入可安全保留同日多类别事件。
- 日线及以上 (`day` / `week` / `month` / `season` / `year` / `year_alt`)：
  `['symbol', 'code', 'open', 'high', 'low', 'close', 'vol', 'amount', 'trading_date']`
- 分钟级 (`min_1` / `min_3` / `min_5` / `min_15` / `min_30` / `min_60`)：
  `['symbol', 'code', 'open', 'high', 'low', 'close', 'vol', 'amount', 'datetime', 'trading_date']`
  - 分钟级增加 `datetime` 列用于区分同交易日内的多根 K 线，并作为 TSDB 排序与去重键。

---

## 2. Python 使用示例

```python
from tdx_ddb import DdbConfig, create_tables, get_bars, get_universe, save_universe, save_history_bar, save_xdxr, load_xdxr

cfg = DdbConfig(host="192.168.50.11", port=8848, user="admin", password="123456")

# 1. 初始化建表（幂等，已存在会自动跳过）
create_tables(cfg)

# 2. 下载并保存代码表，或直接从 DolphinDB 读取已保存清单（支持 sh/sz/hk 与 stock/index/etf）
save_universe(["sh", "sz"], config=cfg)
df_etf = get_universe("etf", config=cfg)
df_sh_stock = get_universe(["sh", "stock"], config=cfg)

# 3. 下载并保存 K 线：
# 3.1 自定义代码的日线（增量：新代码自动全量，已有代码从最新日期续传）
save_history_bar(["other"], ["day"], other_codes=["880823"], mode="all", config=cfg)

# 3.2 指数 + 自定义代码的日线与 1 分钟线
save_history_bar(["index", "other"], ["day", "min_1"], config=cfg)

# 3.3 全量下载股票/ETF 日线与 5 分钟线（支持 KlinePeriod 全部 12 种周期）
save_history_bar(["stock", "etf"], ["day", "min_5"], mode="all", config=cfg)

# 4. 下载并保存 A 股除权除息 / 股本变动（默认 stock + etf）
save_xdxr(config=cfg)
df_xdxr = load_xdxr("sz000001", category=1, config=cfg)

# 5. 从 DolphinDB 读取不复权数据，并结合 xdxr 计算前/后复权（无需再联网通达信）
df_qfq = get_bars("sz000001", "day", count=800, adjust="qfq", round_digits=2, config=cfg)
df_hfq = get_bars(["sz000001", "sh600000"], "day", start_date="2024-01-01", adjust="hfq", config=cfg)
# 若希望保持全历史价格为正且日涨跌幅不变，可改用等比复权 fq_mode="ratio"
df_ratio = get_bars("sz000001", "min_5", count=500, adjust="qfq", fq_mode="ratio", config=cfg)
```

> 若在 Jupyter Notebook 异步函数内调用，可直接使用 `await async_save_universe(...)`、`await async_save_history_bar(...)` 和 `await async_save_xdxr(...)`；纯数据库读取（`get_bars`、`get_universe`、`load_universe`、`load_xdxr`）直接同步调用即可。

---

## 3. 命令行用法

```bash
# 手动激活虚拟环境
source /Users/nuc8/my/project/github/stock/pytdxdata/pytdxdata/.venv/bin/activate
# 或免激活直接通过 uv 运行
# uv run python -m tdx_ddb init

# 建表
python -m tdx_ddb init

# 同步代码表（如仅更新沪市）
python -m tdx_ddb -v universe --markets sh

# 增量下载指数和自定义代码的日线、1 分钟线（默认显示进度条与总耗时）
python -m tdx_ddb -v bars --types index other --periods day min_1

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

# 非交互日志重定向场景可关闭进度条
python -m tdx_ddb --no-progress bars --types stock --periods day

# 启动每日收盘后自动增量调度器（默认启动先跑一次，之后工作日 15:35:00 依次执行：
# save_universe(sh/sz) -> save_history_bar(stock/index/etf, day/min_1/min_5/min_15/min_30) -> save_xdxr(stock/etf)）
python -m tdx_ddb.scheduler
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

---

## 4. Docker 内使用方式

通过项目根目录的 [docker-compose.yml](../docker-compose.yml) 启动容器（容器名 `pytdxdata`，工作目录 `/app`，宿主机源码已实时挂载至 `/app`）：

```bash
docker compose up -d --build
```

### 4.1 在宿主机通过 `docker compose exec` 运行 CLI

```bash
# 建表
docker compose exec pytdxdata python -m tdx_ddb init

# 同步代码表
docker compose exec pytdxdata python -m tdx_ddb -v universe --markets sh sz

# 下载指数 / 股票 / ETF 日线（交互终端默认显示进度条）
docker compose exec pytdxdata python -m tdx_ddb -v bars --types index --periods day --mode all

# 同步除权除息 / 股本变动
docker compose exec pytdxdata python -m tdx_ddb -v xdxr --types stock etf

# 后台或重定向日志时可禁用进度条
docker compose exec -T pytdxdata python -m tdx_ddb --no-progress bars --types stock --periods day

# 容器内后台常驻每日收盘后自动增量调度（含 save_universe + 增量 day/min_1/min_5/min_15/min_30 + save_xdxr）
docker compose exec -d pytdxdata python -m tdx_ddb.scheduler --no-run-on-start --time 15:35:00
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

### 4.4 通过 FastAPI / RPC 远程读取 `tdx_ddb.get_universe` 与 `tdx_ddb.get_bars`

[fastapi_server.py](../examples/fastapi_server.py) 与 [rpc_server.py](../examples/rpc_server.py) 已内置对 `tdx_ddb.get_universe` 与 `tdx_ddb.get_bars` 的封装（服务端自动通过 `DdbConfig.from_env()` 连接 DolphinDB），客户端无需安装 `dolphindb`：

- **FastAPI HTTP（默认端口 `16667`）**：
  ```bash
  curl -s "http://192.168.50.184:16667/ddb/universe?market=etf&limit=100"
  curl -s "http://192.168.50.184:16667/ddb/universe?market=sh,stock&limit=100"
  curl -s "http://192.168.50.184:16667/ddb/bars/sz000001?period=day&count=800&adjust=qfq&round_digits=2"
  curl -s "http://192.168.50.184:16667/ddb/bars?symbols=sz000001,sh880823&period=min_5&start_date=2026-11-01"
  ```
- **RPC 客户端（默认端口 `16668`，支持 Python 3.8.5+）**：
  ```python
  from rpc_client import RpcClient
  tdx = RpcClient("192.168.50.184", 16668)
  uni = tdx.ddb_get_universe("etf")
  bars = tdx.ddb_get_bars("sz000001", period="day", count=800, adjust="qfq", round_digits=2)
  ```
