# pytdxdata 1.0.0 FastAPI HTTP 服务使用说明

本文档对应 [fastapi_server.py](fastapi_server.py)，将 `pytdxdata 1.0.0` 的全部对外能力（`TdxData` 全量聚合接口、`tdx_ddb` DolphinDB 本地标的清单/行情与复权查询、Rust 原生 Parquet 导出、DataFrame 列计划、142 字段字典、`raw.TdxSession` 41 个底层协议命令直通）封装为 HTTP 接口。

> 数据来自通达信公开行情服务器，存在约 15 分钟延时，仅供技术研究与学习。

---

## 1. 启动服务

```bash
# 1. 安装 demo 依赖组（fastapi + uvicorn）
uv sync --group demo

# 2. 启动长驻服务（TdxData 连接池与缓存只在进程启动时创建一次）
uv run --group demo uvicorn examples.fastapi_server:app --host 0.0.0.0 --port 16667
```

启动后可访问：

- Swagger 交互文档：`http://192.168.50.184:16667/docs`
- ReDoc 文档：`http://192.168.50.184:16667/redoc`

---

## 2. 标的写法与通用约定

| 市场 | 写法示例 | 说明 |
|---|---|---|
| A 股（深 / 沪 / 北） | `sz000001`、`sh600000`、`bj920992` | 必须带 `sz`/`sh`/`bj` 前缀 |
| 沪市指数（裸 6 位） | `000001`、`000300`、`881001` | 裸 6 位数字默认视为沪市指数 |
| 港股 | `hk00700`、`hk_gem:08001` | 主板用 `hk` + 5 位代码 |
| 美股 | `usAAPL`、`usNVDA` | `us` + ticker |
| 期货 / 期权 | `cffex:IFL0`、`shf:rbL8`、`zz:AP0`、`dl:mL8`、`gz:siL8` | `市场前缀:合约代码`，支持所有 `ExMarket` 枚举名 |

### 统一 HTTP 状态码

| 状态码 | 含义 |
|---|---|
| `200` | 请求成功 |
| `400` | 参数非法（如标的格式错误、未知周期/指标、非 A 股调用 A 股专用接口等） |
| `404` | 未找到资源（如字段字典不存在该字段、未知 `raw` 命令名） |
| `422` | FastAPI 参数校验失败（缺少必填参数或类型/范围越界） |
| `501` | 缺少可选依赖（如未安装 `pyarrow` 时调用 `/export/kline.parquet` 或 `*.arrow`） |
| `502` | 上游通达信服务器网络/超时/解包异常 |

---

## 3. curl 调用示例

以下示例假设服务运行在 `http://192.168.50.184:16667`，均为开箱即用的纯 `curl` 命令（如需格式化 JSON，可在命令末尾加 `| python3 -m json.tool`，或 `brew install jq` 后加 `| jq .`）。

### 3.1 健康检查、元信息与小数位同步

```bash
# 健康检查（含版本号与 Rust _core 扩展状态）
curl -s http://192.168.50.184:16667/health

# 查看 Rust 扩展与 Parquet schema 版本
curl -s http://192.168.50.184:16667/meta/native

# 查看全部 142 个字段字典 + 11 条约定 + 对账矩阵
curl -s http://192.168.50.184:16667/meta/fields

# 查询单个字段定义（例如 close、settle）
curl -s "http://192.168.50.184:16667/meta/fields?name=settle"

# 只看语义约定（conventions）
curl -s "http://192.168.50.184:16667/meta/fields?section=conventions"

# 查看权威价格小数位表当前状态
curl -s http://192.168.50.184:16667/decimal-points/status

# 手动触发同步沪深权威价格小数位表
curl -s -X POST "http://192.168.50.184:16667/decimal-points/sync?markets=sh,sz"
```

### 3.2 标的清单、报价、快照、竞价与资金流

```bash
# 获取深市标的清单（限制返回前 5 条；默认 full_names=true 自动补全完整名称，传 full_names=false 可跳过补全）
curl -s "http://192.168.50.184:16667/universe?market=sz&limit=5"
curl -s "http://192.168.50.184:16667/universe?market=sz&limit=5&full_names=false"

# 获取港股/美股/中金所清单（全市场可用 market=all，limit=0 表示不截断）
curl -s "http://192.168.50.184:16667/universe?market=hk&limit=5"
curl -s "http://192.168.50.184:16667/universe?market=us&limit=5"
curl -s "http://192.168.50.184:16667/universe?market=cffex&limit=5"

# 跨市场批量报价（A股五档 + 港股 + 美股 + 期货盘口）
curl -s "http://192.168.50.184:16667/quotes?symbols=sh600000,sz000001,hk00700,usAAPL,cffex:IFL0"
curl -s "http://192.168.50.184:16667/quotes?symbols=shf:rbL8"

# 使用自定义字段位查询（走 MAC/EX 0x122B，带股票名称与主力净流入 0x38）
curl -s "http://192.168.50.184:16667/quotes?symbols=sh600000,sz000001&fields=0x00,0x04,0x38"

# 个股特征快照（换手率/活跃度）
curl -s "http://192.168.50.184:16667/snapshot?symbols=sh600000,sz000001"

# 集合竞价数据
curl -s "http://192.168.50.184:16667/auction?symbols=sh600000"

# 个股资金流向（主力/散户净流入）
curl -s "http://192.168.50.184:16667/capital-flow?symbols=sh600000,sz000001"
```

### 3.3 K 线与技术指标

```bash
# 单标的日 K（最近 10 根，前复权）
curl -s "http://192.168.50.184:16667/kline/sh600000?period=day&count=10&adjust=qfq"

# 港股 / 美股 / 期货 K 线
curl -s "http://192.168.50.184:16667/kline/hk00700?period=day&count=5"
curl -s "http://192.168.50.184:16667/kline/cffex:IFL0?period=day&count=5"
curl -s "http://192.168.50.184:16667/kline/shf:rbL8?period=day&count=10"

# 按日期区间拉取 1 分钟 K 线（右端贴近最新时内部走快速倒推）
curl -s "http://192.168.50.184:16667/kline/sh600000?period=min1&start_date=2026-12-01&end_date=2026-12-05"

# 多标的并发批量 K 线（支持 pipeline 参数控制流水线深度）
curl -s "http://192.168.50.184:16667/kline?symbols=sh600000,sz000001,hk00700&period=day&count=5"

# 单标的 K 线 + 技术指标（默认参数）
curl -s "http://192.168.50.184:16667/indicators/sh600000?indicators=MACD,KDJ,RSI&count=5"

# 批量技术指标 + 自定义指标参数（注意对 JSON 进行 URL 编码）
curl -sG "http://192.168.50.184:16667/indicators" \
  --data-urlencode "symbols=sh600000,sz000001" \
  --data-urlencode "indicators=MA,BOLL" \
  --data-urlencode "count=5" \
  --data-urlencode 'params={"MA":{"period":10},"BOLL":{"period":20,"mult":2.0}}'
```

### 3.4 逐笔成交与分时

```bash
# 单标的当日逐笔成交（最近 20 条）
curl -s "http://192.168.50.184:16667/ticks/sh600000?count=20"

# 指定历史日期与偏移量；count=0 表示取全量（最多 50 页）
curl -s "http://192.168.50.184:16667/ticks/sh600000?date=20261204&start=0&count=0"

# 多标的批量逐笔
curl -s "http://192.168.50.184:16667/ticks?symbols=sh600000,hk00700&count=10"

# 单标的当日分时
curl -s "http://192.168.50.184:16667/minutes/sh600000"

# 美股历史分时（返回含北京时间 datetime 与美东交易日 trading_date）
curl -s "http://192.168.50.184:16667/minutes/usAAPL?date=20261204"

# 批量分时缩略采样（约 240 点价格）
curl -s "http://192.168.50.184:16667/minutes?symbols=sh600000,hk00700&sampling=true"
```

### 3.5 基本面：除权除息、财务快照、涨跌停价、F10

```bash
# 除权除息历史（支持单标的或批量 /xdxr?symbols=...）
curl -s "http://192.168.50.184:16667/xdxr/sh600000"
curl -s "http://192.168.50.184:16667/xdxr?symbols=sh600000,sz000001"

# 最新一期财务快照（支持单标的或批量 /finance?symbols=...）
curl -s "http://192.168.50.184:16667/finance/sh600000"
curl -s "http://192.168.50.184:16667/finance?symbols=sh600000,sz000001"

# 涨跌停价：指定昨收（纯本地计算，零网络请求）
curl -s "http://192.168.50.184:16667/price-limits/sz000001?pre_close=10.0"
curl -sG "http://192.168.50.184:16667/price-limits/sh600000" \
  --data-urlencode "name=ST示例" \
  --data-urlencode "pre_close=10.0"

# 涨跌停价：省略 pre_close 时自动从报价获取昨收
curl -s "http://192.168.50.184:16667/price-limits/sz000001"

# F10 公司资料：先查目录，再按 filename / offset / length 取正文
curl -s "http://192.168.50.184:16667/f10/sh600000"
curl -s "http://192.168.50.184:16667/f10/sh600000?section=600000.txt&offset=0&length=4096"
```

### 3.6 市场统计、异动、服务器信息与板块 / 指数

```bash
# 全市场涨跌家数 / 涨跌停数 / 总成交（1.0 已修复 10x 计数偏差）
curl -s http://192.168.50.184:16667/market-stat

# 市场异动（all / sz / sh）
curl -s "http://192.168.50.184:16667/unusual?market=all&count=20"

# 服务器交易时段信息
curl -s http://192.168.50.184:16667/server-info

# MAC K 线偏移信息
curl -s "http://192.168.50.184:16667/kline-offset?offset=0&count=1"

# 板块列表（all / industry / concept / style）
curl -s "http://192.168.50.184:16667/boards?kind=industry&count=200"

# 板块成分股报价（附加 0x38 主力净流入字段）
curl -s "http://192.168.50.184:16667/board/members/881001?count=20&fields=0x00,0x04,0x38"

# 个股所属板块（单只 / 批量）
curl -s "http://192.168.50.184:16667/board/of/sz000001"
curl -s "http://192.168.50.184:16667/board/of?symbols=sz000001,sh600000"

# 板块汇总 / 当日排行 / N日涨幅排行
curl -s "http://192.168.50.184:16667/board/summary/881001"
curl -s "http://192.168.50.184:16667/board/ranking?kind=industry&top_n=10"
curl -s "http://192.168.50.184:16667/board/change-ranking?kind=industry&days=20&top_n=10"

# 指数成分股报价（裸 6 位按指数语义解析，000300=沪深300）
curl -s "http://192.168.50.184:16667/index/members/000300?count=10"

# 指数成分成交汇总（每分钟成交量与笔数累加，cumulative=true 附加累计曲线）
curl -s "http://192.168.50.184:16667/index/trade-stats/000016?cumulative=true"

# 多日批量指数成分成交汇总（成分只查一次）
curl -s "http://192.168.50.184:16667/index/trade-stats-multi/000016?dates=20261204,today&cumulative=true"
```

### 3.7 服务器文件下载与解析

```bash
# 下载原始服务器文件字节（如 tdxhy.cfg / block_gn.dat / tdxfin/gpcw.txt）
curl -s "http://192.168.50.184:16667/file/tdxhy.cfg" -o tdxhy.cfg

# 解析通达信板块定义文件（block_zs.dat / block_gn.dat / block_fg.dat）
curl -s "http://192.168.50.184:16667/block/block_gn.dat"

# 行业分类映射（支持 codes 过滤）
curl -s "http://192.168.50.184:16667/industry-map?codes=600000,000001,300750"

# 历史专业财报文件索引列表
curl -s "http://192.168.50.184:16667/financial/list"

# 下载并解析指定期财报（支持 code 过滤与 limit 限制）
curl -s "http://192.168.50.184:16667/financial/records/gpcw20260331.zip?code=600000"
```

### 3.8 Parquet / Arrow / DataFrame 导出（1.0.0 新增）

```bash
# 报价导出 Parquet（Rust _core 原生写出，不依赖 pyarrow）
curl -s "http://192.168.50.184:16667/export/quotes.parquet?symbols=sh600000,sz000001,hk00700" -o quotes.parquet

# K 线导出 Parquet / Arrow IPC（需安装 pyarrow）
curl -s "http://192.168.50.184:16667/export/kline.parquet?symbols=sh600000&period=day&count=30" -o kline.parquet
curl -s "http://192.168.50.184:16667/export/quotes.arrow?symbols=sh600000,sz000001" -o quotes.arrow
curl -s "http://192.168.50.184:16667/export/kline.arrow?symbols=sh600000&period=day&count=30" -o kline.arrow

# 经 frames.to_frame 转换为 DataFrame 规范列（支持 polars 或 pandas）
curl -s "http://192.168.50.184:16667/frames/kline?symbols=sh600000,sz000001&count=5&backend=polars"
```

### 3.9 `raw.TdxSession` 底层 41 命令直通（1.0.0 新增）

```bash
# 列出全部 41 个直通命令及其通道和签名
curl -s http://192.168.50.184:16667/raw/commands

# 直通标准通道五档报价 GetSecurityQuotesCmd（market: 0=深 1=沪 2=北）
curl -s -X POST "http://192.168.50.184:16667/raw/get_security_quotes" \
  -H "Content-Type: application/json" \
  -d '{"stocks": [[1, "600000"], [0, "000001"]]}'

# 直通标准通道 K 线 GetSecurityBarsCmd（category=4 表示日线）
curl -s -X POST "http://192.168.50.184:16667/raw/get_security_bars" \
  -H "Content-Type: application/json" \
  -d '{"market": 1, "code": "600000", "category": 4, "start": 0, "count": 5}'

# 直通 MAC 通道服务器信息 MacServerInfoCmd（无参数传 {}）
curl -s -X POST "http://192.168.50.184:16667/raw/mac_server_info" \
  -H "Content-Type: application/json" \
  -d '{}'

# 直通 EX 通道商品总数 GetExInstrumentCountCmd
curl -s -X POST "http://192.168.50.184:16667/raw/get_ex_instrument_count" \
  -H "Content-Type: application/json" \
  -d '{}'
```

### 3.10 DolphinDB 本地标的清单、行情与全量数据集读写（`tdx_ddb`）

服务端默认通过 `DdbConfig.from_env()` 读取 DolphinDB 连接配置（`TDX_DDB_HOST` / `TDX_DDB_PORT` / `TDX_DDB_USER` / `TDX_DDB_PASSWORD`）：

#### 1) 代码清单与跨市场 / 复权 K 线读取

```bash
# 从 DolphinDB 读取本地代码清单（market 直接支持 sz/sh/hk 与 stock/index/etf，也支持混传与分页）
curl -s "http://192.168.50.184:16667/ddb/universe?market=etf&limit=100"
curl -s "http://192.168.50.184:16667/ddb/universe?market=sh,stock&limit=100"
curl -s "http://192.168.50.184:16667/ddb/universe?symbols=sz000001,sh600000"

# 单标的读取 DolphinDB 日线并计算通达信前复权（最近 800 根，保留 2 位小数）
curl -s "http://192.168.50.184:16667/ddb/bars/sz000001?period=day&count=800&adjust=qfq&round_digits=2"

# 读取 5 分钟线并改用等比复权因子（fq_mode=ratio）
curl -s "http://192.168.50.184:16667/ddb/bars/sz000001?period=min_5&count=500&adjust=qfq&fq_mode=ratio"

# 读取港股并启用 normalize_vol=true（主板/基金/港股通按 ×100 折算为股，可转债按 ×10 折算为张）
curl -s "http://192.168.50.184:16667/ddb/bars/hk00700?period=day&count=30&normalize_vol=true"

# 读取期货日线/分钟线（自动路由到 fut_<period>，额外返回 settle 结算价与 position 持仓量）
curl -s "http://192.168.50.184:16667/ddb/bars/cffex:IFL0?period=day&count=30"

# 批量按日期区间读取多只标的（period 同时兼容 min5 与 min_5 等写法；不传 count 与日期时返回全部历史）
curl -s "http://192.168.50.184:16667/ddb/bars?symbols=sz000001,sh600000,sh880823&period=day&start_date=2024-01-01&adjust=hfq"
```

#### 2) 扩展行情与基本面 / 板块数据集读取

| 路由 | 对应存储表 | 关键查询参数 |
| --- | --- | --- |
| `GET /ddb/ticks` / `GET /ddb/ticks/{symbol}` | `dfs://tdx_tick.ticks` | `symbols`, `start_date`, `end_date`, `limit`, `normalize_vol` |
| `GET /ddb/auction` | `dfs://tdx_tick.auction` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/minutes` | `dfs://tdx_min.minutes` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/capital-flow` | `dfs://tdx_day.capital_flow` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/snapshot` | `dfs://tdx_day.daily_snapshot` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/finance` | `dfs://tdx_meta.finance_snapshot` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/financial-reports` | `dfs://tdx_meta.financial_reports` | `symbols`, `report_date`, `start_date`, `end_date`, `parse_fields`, `limit` |
| `GET /ddb/industry` | `dfs://tdx_meta.industry_history` | `symbols`, `trading_date`, `start_date`, `end_date`, `limit` |
| `GET /ddb/blocks` | `dfs://tdx_meta.block_members` | `board`, `category`, `symbols`, `trading_date`, `limit` |
| `GET /ddb/boards` | `dfs://tdx_meta.boards` | `kind`, `symbols`, `trading_date`, `limit` |
| `GET /ddb/index-members` | `dfs://tdx_meta.index_members` | `index`, `symbols`, `trading_date`, `limit` |
| `GET /ddb/unusual` | `dfs://tdx_day.unusual_events` | `symbols`, `start_date`, `end_date`, `limit` |
| `GET /ddb/index-trade-stats` | `dfs://tdx_min.index_trade_stats` | `index`, `start_date`, `end_date`, `limit` |

```bash
# 1. 逐笔成交（批量或单标的，支持 normalize_vol）
curl -s "http://192.168.50.184:16667/ddb/ticks?symbols=sz000001,sh600000&start_date=2026-12-01&limit=20"
curl -s "http://192.168.50.184:16667/ddb/ticks/hk00700?start_date=2026-12-01&normalize_vol=true&limit=20"

# 2. 集合竞价 / 分时走势
curl -s "http://192.168.50.184:16667/ddb/auction?symbols=sz000001&start_date=2026-12-01&limit=20"
curl -s "http://192.168.50.184:16667/ddb/minutes?symbols=sh600000&start_date=2026-12-01&limit=20"

# 3. 资金流向 / 个股特征快照（含换手率）/ 财务快照
curl -s "http://192.168.50.184:16667/ddb/capital-flow?symbols=sz000001,sh600000&start_date=2026-12-01&limit=20"
curl -s "http://192.168.50.184:16667/ddb/snapshot?symbols=sz000001&start_date=2026-12-01&limit=20"
curl -s "http://192.168.50.184:16667/ddb/finance?symbols=sz000001&limit=10"

# 4. 专业历史财报 gpcw（parse_fields=true 返回解析后的 fields 字典；false 返回原始 fields_json）
curl -s "http://192.168.50.184:16667/ddb/financial-reports?symbols=000001&report_date=2026-09-30&parse_fields=true&limit=5"

# 5. 行业历史 / 板块成分 / 板块行情 / 指数成分 / 市场异动 / 指数分钟笔数汇总
curl -s "http://192.168.50.184:16667/ddb/industry?symbols=sz000001,sh600000&limit=20"
curl -s "http://192.168.50.184:16667/ddb/blocks?board=%E5%8D%8A%E5%AF%BC%E4%BD%93&limit=20"
curl -s "http://192.168.50.184:16667/ddb/boards?kind=industry&limit=20"
curl -s "http://192.168.50.184:16667/ddb/index-members?index=sh000016&limit=50"
curl -s "http://192.168.50.184:16667/ddb/unusual?symbols=sz000001&limit=20"
curl -s "http://192.168.50.184:16667/ddb/index-trade-stats?index=sh000016&limit=20"
```

#### 3) 按需触发入库：`POST /ddb/sync/{dataset}`

支持的数据集名：`universe`、`bars`、`xdxr`、`ticks`、`auction`、`minutes`、`capital_flow`、`daily_snapshot`（别名 `snapshot`）、`finance_snapshot`（别名 `finance`）、`financial_reports`、`industry_history`（别名 `industry`）、`block_members`（别名 `blocks`）、`boards`、`index_members`、`unusual_events`（别名 `unusual`）、`index_trade_stats`（也兼容连字符写法如 `capital-flow`）。请求体 JSON 字段透传给对应的 `async_save_*` 函数（服务端自动复用长驻连接池 `td`）：

```bash
# 同步代码清单 / 跨市场 K 线 / 除权除息
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/universe" -H "Content-Type: application/json" -d '{"markets":["sh","sz","hk","us","cffex"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/bars" -H "Content-Type: application/json" -d '{"symbols":["sz000001","hk00700","cffex:IFL0"],"periods":["day","min_5"],"normalize_vol":true}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/xdxr" -H "Content-Type: application/json" -d '{"symbols":["sz000001","sh600000"]}'

# 同步逐笔 / 竞价 / 分时 / 资金流 / 快照 / 异动 / 指数统计
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/ticks" -H "Content-Type: application/json" -d '{"symbols":["sz000001","hk00700"],"normalize_vol":true}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/auction" -H "Content-Type: application/json" -d '{"symbols":["sz000001"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/minutes" -H "Content-Type: application/json" -d '{"symbols":["sh600000"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/capital_flow" -H "Content-Type: application/json" -d '{"symbols":["sz000001","sh600000"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/daily_snapshot" -H "Content-Type: application/json" -d '{"symbols":["sz000001"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/unusual_events" -H "Content-Type: application/json" -d '{"market":"all"}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/index_trade_stats" -H "Content-Type: application/json" -d '{"indexes":["sh000016"]}'

# 同步财务快照 / 专业财报 gpcw（支持 limit_files 与 force）/ 行业 / 板块成分 / 板块行情 / 指数成分
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/finance_snapshot" -H "Content-Type: application/json" -d '{"symbols":["sz000001"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/financial_reports" -H "Content-Type: application/json" -d '{"limit_files":4}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/industry_history" -H "Content-Type: application/json" -d '{}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/block_members" -H "Content-Type: application/json" -d '{}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/boards" -H "Content-Type: application/json" -d '{"kinds":["industry","concept","style"]}'
curl -s -X POST "http://192.168.50.184:16667/ddb/sync/index_members" -H "Content-Type: application/json" -d '{"indexes":["sh000016","sh000300"]}'
```

---

## 4. 运行测试

```bash
# 运行 FastAPI 服务测试（离线 mock，41 项用例）
uv run --group demo pytest tests/test_fastapi_server.py -v
```
