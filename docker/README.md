# Docker 部署与开发指南

通过 [docker-compose.yml](file:///Users/nuc8/my/project/github/stock/pytdxdata/pytdxdata/docker-compose.yml) 一键在容器内同时启动以下三个服务，并将宿主机项目源码实时挂载到容器 `/app`：

| 服务 | 端口 | 地址示例 | 说明 |
| --- | --- | --- | --- |
| JupyterLab | `16666` | `http://192.168.50.184:16666/lab` | 已关闭密码与 Token 验证，根目录为 `/app` |
| FastAPI | `16667` | `http://192.168.50.184:16667/docs` | 运行 `examples/fastapi_server.py`，默认开启源码热重载 |
| RPC Server | `16668` | `RpcClient("127.0.0.1", 16668)` | 运行 `examples/rpc_server.py` |

## 常用命令

```bash
# 构建并后台启动
docker compose up -d --build

# 查看合并日志
docker compose logs -f

# 查看服务健康状态
docker compose ps

# 进入容器执行 tdx_ddb（初始化含衍生品 fut_* 与全部扩展表）
docker compose exec pytdxdata python -m tdx_ddb init --include-futures --include-extra
docker compose exec pytdxdata python -m tdx_ddb --help
docker compose exec pytdxdata python -c "from tdx_ddb import get_universe, get_bars; print(len(get_universe('stock')), len(get_bars('sz000001', 'day', count=3, adjust='qfq')))"

# 启动每日收盘自动同步（带高性价比 --extra 扩展数据集）
docker compose exec -d pytdxdata python -m tdx_ddb.scheduler --extra capital_flow daily_snapshot finance_snapshot financial_reports industry_history boards index_members block_members unusual_events

# 通过 HTTP / RPC 远程读写容器所连 DolphinDB 数据集（宿主机或外部客户端均可调用）
curl -s "http://127.0.0.1:16667/ddb/universe?market=etf&limit=5"
curl -s "http://127.0.0.1:16667/ddb/bars/sz000001?period=day&count=3&adjust=qfq"
curl -s "http://127.0.0.1:16667/ddb/capital-flow?symbols=sz000001&limit=5"
curl -s -X POST "http://127.0.0.1:16667/ddb/sync/capital_flow" -H "Content-Type: application/json" -d '{"symbols":["sz000001"]}'
python examples/rpc_client.py  # 或调用 ddb_get_* / ddb_sync(...)

# 停止并移除容器（保留缓存卷）
docker compose down
```

## 关于宿主机源码挂载与 Rust 扩展

- 容器启动时会将宿主机项目目录挂载到 `/app`（包含 `src/`、`tdx_ddb/`、`examples/`、`notebook/`、`tests/`）。
- 镜像构建阶段会在 Linux 环境中编译 Rust `_core.abi3.so` 并单独存放在 `/opt/native/_core.abi3.so`，避免被宿主机 macOS 的 `.so` 二进制覆盖，运行期通过环境变量 `PYTDXDATA_NATIVE_SO` 自动加载。
- FastAPI、RPC、JupyterLab 的磁盘缓存独立存放在 Docker 命名卷 `tdx_docker_cache`（`/var/cache/pytdxdata`）中，避免与宿主机 `./tdx_cache` 发生 SQLite WAL 文件锁冲突。
