"""每日收盘后增量下载任务调度器：同步代码表、stock/index/etf 的日线/1分钟/5分钟/15分钟/30分钟 K 线与 xdxr。"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import threading
import time
import warnings
from collections import namedtuple
from collections.abc import Callable, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

# 确保直接以 `python tdx_ddb/scheduler.py` 启动时也能导入项目根目录的 tdx_ddb
_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from tdx_ddb._helpers import run_async, tdx_client
from tdx_ddb.config import DdbConfig
from tdx_ddb.fundamentals import (
    async_save_block_members,
    async_save_boards,
    async_save_finance_snapshot,
    async_save_financial_reports,
    async_save_index_members,
    async_save_industry_history,
)
from tdx_ddb.history_bar import BarSyncStats, async_save_history_bar, save_history_bar
from tdx_ddb.market_data import (
    async_save_auction,
    async_save_capital_flow,
    async_save_daily_snapshot,
    async_save_index_trade_stats,
    async_save_minutes,
    async_save_ticks,
    async_save_unusual,
)
from tdx_ddb.schema import create_tables
from tdx_ddb.universe import async_save_universe, save_universe
from tdx_ddb.xdxr import async_save_xdxr, save_xdxr

DEFAULT_EXTRA_DATASETS: tuple[str, ...] = (
    "capital_flow",
    "daily_snapshot",
    "finance_snapshot",
    "financial_reports",
    "industry_history",
    "block_members",
    "boards",
    "index_members",
    "unusual_events",
    "minutes",
    "auction",
    "ticks",
    "index_trade_stats",
)


_EXTRA_RUNNERS: dict[str, tuple[Callable[..., Any], dict[str, Any], bool]] = {
    # dataset -> (async_fn, default_kwargs, accepts_show_progress)
    "capital_flow": (async_save_capital_flow, {"data_types": ("stock",)}, True),
    "daily_snapshot": (async_save_daily_snapshot, {"data_types": ("stock",)}, True),
    "finance_snapshot": (async_save_finance_snapshot, {"data_types": ("stock",)}, True),
    "financial_reports": (async_save_financial_reports, {}, True),
    "industry_history": (async_save_industry_history, {}, False),
    "block_members": (async_save_block_members, {}, False),
    "boards": (async_save_boards, {}, False),
    "index_members": (async_save_index_members, {}, False),
    "unusual_events": (async_save_unusual, {}, False),
    "minutes": (async_save_minutes, {"data_types": ("stock", "index", "etf")}, True),
    "auction": (async_save_auction, {"data_types": ("stock",)}, True),
    "ticks": (async_save_ticks, {"data_types": ("stock",)}, True),
    "index_trade_stats": (async_save_index_trade_stats, {}, False),
}


async def _async_run_extra_dataset(name: str, cfg: DdbConfig, td: Any, *, prog: bool) -> Any:
    spec = _EXTRA_RUNNERS.get(name)
    if spec is None:
        raise ValueError(f"未知扩展同步数据集: {name!r}，可选: {', '.join(DEFAULT_EXTRA_DATASETS)}")
    fn, base_kwargs, has_prog = spec
    kwargs = dict(base_kwargs, config=cfg, td=td)
    if has_prog:
        kwargs["show_progress"] = prog
    return await fn(**kwargs)


def _run_extra_dataset(name: str, cfg: DdbConfig, *, prog: bool) -> Any:
    return run_async(lambda: _async_run_extra_dataset(name, cfg, None, prog=prog))


_ORIG_SYNC_FUNCS = (create_tables, save_universe, save_history_bar, save_xdxr, _run_extra_dataset)

log = logging.getLogger("tdx_ddb.scheduler")


class Scheduler:
    """每日定时任务调度器。

    保留 ``addJob(job, dayOfWeek, timeOfDay)`` / ``start()`` / ``shutdown()`` 接口，
    同时支持跨午夜时间窗口、同日防重入与单次执行异常隔离。
    """

    Job = namedtuple("Job", "job dayOfWeek timeOfDay")
    precision = 2.0  # 轮询间隔（秒）

    def __init__(
        self,
        *,
        now_fn: Callable[[], datetime] = datetime.now,
    ) -> None:
        self._jobs: list[Scheduler.Job] = []
        self._active = False
        self._hand: threading.Thread | None = None
        self._preTime: str | None = None
        self._ran_today: set[tuple[date, int]] = set()
        self._now_fn = now_fn

    def addJob(
        self,
        job: Callable[[], object],
        dayOfWeek: set[int],
        timeOfDay: str,
    ) -> None:
        """注册定时任务。

        参数:
            job: 无参回调处理函数。
            dayOfWeek: 星期集合，如 ``{1, 2, 3, 4, 5}``（周一=1 .. 周日=7）。
            timeOfDay: 触发时间 ``HH:MM:SS``，如 ``'15:35:00'``。
        """
        self._jobs.append(self.Job(job, set(dayOfWeek), str(timeOfDay)))

    def step(self) -> None:
        """执行单次轮询检查（便于单元测试直接推进状态）。"""
        now = self._now_fn()
        today = now.date()
        day_of_week = now.weekday() + 1
        cur_time = now.strftime("%H:%M:%S")

        if self._preTime is not None:
            # 跨过午夜 00:00 时保留当日标记、重置对比起点，防止跨天漏触发
            if cur_time < self._preTime:
                self._ran_today = {k for k in self._ran_today if k[0] == today}
                pre = "00:00:00"
            else:
                pre = self._preTime

            for idx, item in enumerate(self._jobs):
                key = (today, idx)
                if (
                    day_of_week in item.dayOfWeek
                    and key not in self._ran_today
                    and pre <= item.timeOfDay <= cur_time
                ):
                    self._ran_today.add(key)
                    try:
                        item.job()
                    except Exception:
                        job_name = getattr(item.job, "__name__", repr(item.job))
                        log.exception("调度任务 %s 执行失败", job_name)

        self._preTime = cur_time

    def _run(self) -> None:
        while self._active:
            self.step()
            time.sleep(self.precision)

    def start(self) -> None:
        """启动后台调度线程。"""
        if self._active:
            return
        self._active = True
        self._hand = threading.Thread(target=self._run, name="tdx-scheduler", daemon=True)
        self._hand.start()

    def shutdown(self, timeout: float | None = 3.0) -> None:
        """停止后台调度线程并等待退出（默认最多等 ``timeout`` 秒）。"""
        self._active = False
        if self._hand is not None:
            self._hand.join(timeout=timeout)
        self._hand = None
        self._preTime = None


async def async_sync_after_close(
    config: DdbConfig | None = None,
    *,
    data_types: Sequence[str] = ("stock", "index", "etf"),
    periods: Sequence[str] = ("day", "min_1", "min_5", "min_15", "min_30"),
    include_xdxr: bool = True,
    xdxr_types: Sequence[str] = ("stock", "etf"),
    extra_datasets: Sequence[str] = (),
    show_progress: bool | None = None,
) -> dict[str, BarSyncStats]:
    """异步执行一次收盘后增量同步：全程复用单条 ``TdxData`` 连接池。"""
    cfg = config or DdbConfig.from_env()
    prog = sys.stderr.isatty() if show_progress is None else bool(show_progress)

    log.info("开始收盘后增量同步 (DolphinDB=%s:%s)...", cfg.host, cfg.port)
    create_tables(cfg)

    async with tdx_client(None, cfg, use_cache=False) as client:
        uni_res = await async_save_universe(["sh", "sz"], config=cfg, td=client, show_progress=prog)
        log.info("代码表同步完成: %d 条 (耗时 %.2fs)", uni_res.rows, uni_res.elapsed_seconds)

        stats = await async_save_history_bar(
            data_types=list(data_types),
            periods=list(periods),
            mode="incremental",
            config=cfg,
            td=client,
            show_progress=prog,
        )
        for period_name, st in stats.items():
            log.info(
                "[%s] 写入 %d 行 (增量=%d, 新标的=%d, 失败=%d, 耗时=%.2fs)",
                period_name,
                st.rows_written,
                st.incremental_symbols,
                st.full_symbols,
                len(st.failed_symbols),
                st.elapsed_seconds,
            )

        if include_xdxr:
            xd_st = await async_save_xdxr(list(xdxr_types), config=cfg, td=client, show_progress=prog)
            log.info(
                "[xdxr] 成功 %d/%d 只, 写入 %d 行, 失败 %d 只 (耗时 %.2fs)",
                xd_st.succeeded_symbols,
                xd_st.target_symbols,
                xd_st.rows_written,
                len(xd_st.failed_symbols),
                xd_st.elapsed_seconds,
            )

        for ds in extra_datasets:
            try:
                ex_st = await _async_run_extra_dataset(ds, cfg, client, prog=prog)
                log.info(
                    "[%s] 目标=%d, 写入=%d 行, 失败=%d (耗时 %.2fs)",
                    ex_st.dataset,
                    ex_st.target_count,
                    ex_st.rows_written,
                    len(ex_st.failed_items),
                    ex_st.elapsed_seconds,
                )
            except Exception:
                log.exception("扩展数据集 %s 同步失败（已隔离，继续后续任务）", ds)

    return stats


def sync_after_close(
    config: DdbConfig | None = None,
    *,
    data_types: Sequence[str] = ("stock", "index", "etf"),
    periods: Sequence[str] = ("day", "min_1", "min_5", "min_15", "min_30"),
    include_xdxr: bool = True,
    xdxr_types: Sequence[str] = ("stock", "etf"),
    extra_datasets: Sequence[str] = (),
    show_progress: bool | None = None,
) -> dict[str, BarSyncStats]:
    """执行一次收盘后增量同步：代码表 + K 线（增量）+ 除权除息 + 可选扩展数据集。"""
    # 若模块函数未被测试 monkeypatch，则复用单一 TdxData 连接池走异步总编排，避免多步反复重连
    if (create_tables, save_universe, save_history_bar, save_xdxr, _run_extra_dataset) == _ORIG_SYNC_FUNCS:
        return asyncio.run(
            async_sync_after_close(
                config,
                data_types=data_types,
                periods=periods,
                include_xdxr=include_xdxr,
                xdxr_types=xdxr_types,
                extra_datasets=extra_datasets,
                show_progress=show_progress,
            )
        )

    cfg = config or DdbConfig.from_env()
    prog = sys.stderr.isatty() if show_progress is None else bool(show_progress)

    log.info("开始收盘后增量同步 (DolphinDB=%s:%s)...", cfg.host, cfg.port)
    create_tables(cfg)

    uni_res = save_universe(["sh", "sz"], config=cfg, show_progress=prog)
    log.info("代码表同步完成: %d 条 (耗时 %.2fs)", uni_res.rows, uni_res.elapsed_seconds)

    stats = save_history_bar(
        data_types=list(data_types),
        periods=list(periods),
        mode="incremental",
        config=cfg,
        show_progress=prog,
    )
    for period_name, st in stats.items():
        log.info(
            "[%s] 写入 %d 行 (增量=%d, 新标的=%d, 失败=%d, 耗时=%.2fs)",
            period_name,
            st.rows_written,
            st.incremental_symbols,
            st.full_symbols,
            len(st.failed_symbols),
            st.elapsed_seconds,
        )

    if include_xdxr:
        xd_st = save_xdxr(list(xdxr_types), config=cfg, show_progress=prog)
        log.info(
            "[xdxr] 成功 %d/%d 只, 写入 %d 行, 失败 %d 只 (耗时 %.2fs)",
            xd_st.succeeded_symbols,
            xd_st.target_symbols,
            xd_st.rows_written,
            len(xd_st.failed_symbols),
            xd_st.elapsed_seconds,
        )

    for ds in extra_datasets:
        try:
            ex_st = _run_extra_dataset(ds, cfg, prog=prog)
            log.info(
                "[%s] 目标=%d, 写入=%d 行, 失败=%d (耗时 %.2fs)",
                ex_st.dataset,
                ex_st.target_count,
                ex_st.rows_written,
                len(ex_st.failed_items),
                ex_st.elapsed_seconds,
            )
        except Exception:
            log.exception("扩展数据集 %s 同步失败（已隔离，继续后续任务）", ds)

    return stats


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tdx_ddb.scheduler",
        description="每日收盘后自动同步代码表、stock/index/etf 日线/1分钟/5分钟/15分钟/30分钟增量 K 线及 save_xdxr 除权除息",
    )
    parser.add_argument("--time", default="15:35:00", help="每日触发时间 HH:MM:SS (默认 15:35:00)")
    parser.add_argument(
        "--days",
        type=int,
        nargs="+",
        default=[1, 2, 3, 4, 5],
        help="执行星期集合 1..7 (默认 1 2 3 4 5)",
    )
    parser.add_argument(
        "--no-run-on-start",
        action="store_true",
        help="启动时不立即跑一次，仅等待定时触发",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="仅立即执行一次同步后退出（适用于系统 cron）",
    )
    parser.add_argument("--skip-xdxr", action="store_true", help="跳过除权除息 xdxr 同步")
    parser.add_argument(
        "--extra",
        nargs="+",
        default=[],
        choices=list(DEFAULT_EXTRA_DATASETS),
        help="额外每日同步的扩展数据集（如 capital_flow daily_snapshot finance_snapshot financial_reports）",
    )
    parser.add_argument(
        "--all-extra",
        action="store_true",
        help="同步全部扩展数据集（资金流/快照/财务/专业财报/行业/板块/指数成分/异动/分时/竞价/逐笔/指数统计）",
    )
    parser.add_argument("--host", default=None, help="DolphinDB host")
    parser.add_argument("--port", type=int, default=None, help="DolphinDB port")
    parser.add_argument("--user", default=None, help="DolphinDB user")
    parser.add_argument("--password", default=None, help="DolphinDB password")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    warnings.filterwarnings("ignore")
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = _build_parser().parse_args(argv)

    cfg = DdbConfig.from_env()
    if args.host is not None:
        cfg.host = args.host
    if args.port is not None:
        cfg.port = args.port
    if args.user is not None:
        cfg.user = args.user
    if args.password is not None:
        cfg.password = args.password

    include_xdxr = not args.skip_xdxr
    extra_datasets = list(DEFAULT_EXTRA_DATASETS) if args.all_extra else list(args.extra)
    if args.once:
        sync_after_close(cfg, include_xdxr=include_xdxr, extra_datasets=extra_datasets)
        return 0

    if not args.no_run_on_start:
        sync_after_close(cfg, include_xdxr=include_xdxr, extra_datasets=extra_datasets)

    go = Scheduler()
    go.addJob(
        lambda: sync_after_close(
            cfg, include_xdxr=include_xdxr, extra_datasets=extra_datasets
        ),
        set(args.days),
        args.time,
    )
    go.start()
    log.info("调度器已启动: days=%s, time=%s", sorted(set(args.days)), args.time)

    stopping = False

    def _stop(signum: int, _frame: object = None) -> None:
        nonlocal stopping
        stopping = True
        if signum == signal.SIGINT:
            # 再次 Ctrl-C 时立即触发默认 KeyboardInterrupt，避免任务收尾期卡死终端
            signal.signal(signal.SIGINT, signal.default_int_handler)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    try:
        while not stopping:
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        log.info("收到退出信号，正在关闭调度器...")
        go.shutdown(timeout=3.0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
