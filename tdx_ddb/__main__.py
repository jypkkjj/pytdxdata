"""tdx_ddb 命令行入口：建表、同步代码表、同步历史/增量 K 线。"""
from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Sequence

from ._progress import format_duration
from .config import PERIOD_MAP, VALID_DATA_TYPES, DdbConfig
from .history_bar import save_history_bar
from .schema import create_tables
from .universe import save_universe
from .xdxr import save_xdxr


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tdx_ddb",
        description="pytdxdata -> DolphinDB 数据同步工具",
    )
    parser.add_argument("--host", default=None, help="DolphinDB host (默认 192.168.50.11)")
    parser.add_argument("--port", type=int, default=None, help="DolphinDB port (默认 8848)")
    parser.add_argument("--user", default=None, help="DolphinDB user (默认 admin)")
    parser.add_argument("--password", default=None, help="DolphinDB password")
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="输出详细同步日志",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="禁用进度条输出",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="创建 DolphinDB 数据库和表")
    p_init.add_argument(
        "--periods",
        nargs="+",
        default=None,
        choices=list(PERIOD_MAP.keys()),
        help="仅创建指定周期表（默认全部 12 个周期）",
    )
    p_init.add_argument(
        "--drop-existing",
        action="store_true",
        help="若表已存在则先删除重建（谨慎）",
    )

    p_uni = sub.add_parser("universe", help="下载 get_universe 并更新 DolphinDB universe 表")
    p_uni.add_argument(
        "--markets",
        nargs="+",
        default=["sh", "sz"],
        help="市场列表，如 sh sz 或 all（默认 sh sz）",
    )
    p_uni.add_argument(
        "--no-full-names",
        action="store_true",
        help="跳过 A 股完整名称补全（更快但部分名称 8 字节截断）",
    )

    p_bars = sub.add_parser("bars", help="下载 get_bars 并保存到 DolphinDB")
    p_bars.add_argument(
        "--types",
        nargs="+",
        default=["stock"],
        choices=list(VALID_DATA_TYPES),
        help="数据类型：stock index etf other all",
    )
    p_bars.add_argument(
        "--periods",
        nargs="+",
        default=["day"],
        choices=list(PERIOD_MAP.keys()),
        help="K 线周期，支持 KlinePeriod 全部周期",
    )
    p_bars.add_argument(
        "--mode",
        default="incremental",
        choices=["incremental", "all"],
        help="下载模式：incremental（增量）或 all（全量）",
    )
    p_bars.add_argument("--start-date", default=None, help="可选开始日期 YYYY-MM-DD")
    p_bars.add_argument("--end-date", default=None, help="可选结束日期 YYYY-MM-DD")
    p_bars.add_argument(
        "--other",
        nargs="+",
        default=None,
        help="自定义 other 代码列表（默认 880823）",
    )
    p_bars.add_argument(
        "--adjust",
        default="none",
        choices=["none", "qfq", "hfq"],
        help="复权方式（默认 none）",
    )
    p_bars.add_argument("--batch-size", type=int, default=200, help="每批写库标的数量")
    p_bars.add_argument("--concurrency", type=int, default=8, help="逐只下载并发数")

    p_xdxr = sub.add_parser("xdxr", help="下载 A 股 get_xdxr 除权除息历史并写入 DolphinDB")
    p_xdxr.add_argument(
        "--types",
        nargs="+",
        default=["stock", "etf"],
        choices=list(VALID_DATA_TYPES),
        help="数据类型（默认 stock etf）",
    )
    p_xdxr.add_argument(
        "--symbols",
        nargs="+",
        default=None,
        help="显式指定 A 股标的列表（传入后忽略 --types）",
    )
    p_xdxr.add_argument("--other", nargs="+", default=None, help="自定义 other 代码列表")
    p_xdxr.add_argument("--batch-size", type=int, default=200, help="每批写库标的数量")
    p_xdxr.add_argument("--concurrency", type=int, default=12, help="并发拉取协程数")
    return parser


def _config_from_args(args: argparse.Namespace) -> DdbConfig:
    cfg = DdbConfig.from_env()
    if args.host is not None:
        cfg.host = args.host
    if args.port is not None:
        cfg.port = args.port
    if args.user is not None:
        cfg.user = args.user
    if args.password is not None:
        cfg.password = args.password
    return cfg


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    cfg = _config_from_args(args)

    if args.command == "init":
        res = create_tables(
            cfg,
            periods=args.periods,
            drop_existing=args.drop_existing,
        )
        for key, created in res.items():
            status = "新建" if created else "已存在"
            print(f"{key}: {status}")
        return 0

    if args.command == "universe":
        res = save_universe(
            args.markets,
            full_names=not args.no_full_names,
            config=cfg,
            show_progress=not args.no_progress,
        )
        print(
            f"universe 同步完成: markets={res.markets}, "
            f"deleted={res.deleted_markets}, rows={res.rows}, "
            f"耗时={format_duration(res.elapsed_seconds)}"
        )
        return 0

    if args.command == "bars":
        t0 = time.perf_counter()
        res = save_history_bar(
            data_types=args.types,
            periods=args.periods,
            mode=args.mode,
            start_date=args.start_date,
            end_date=args.end_date,
            other_codes=args.other,
            adjust=args.adjust,
            config=cfg,
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            show_progress=not args.no_progress,
        )
        total_elapsed = time.perf_counter() - t0
        for period_name, st in res.items():
            print(
                f"[{period_name}] {st.db_path}/{st.table_name}: "
                f"targets={st.target_symbols}, inc={st.incremental_symbols}, "
                f"full={st.full_symbols}, rows={st.rows_written}, "
                f"failed={len(st.failed_symbols)}, 耗时={format_duration(st.elapsed_seconds)}"
            )
        print(f"全部完成，总下载时长: {format_duration(total_elapsed)}")
        return 0

    if args.command == "xdxr":
        st = save_xdxr(
            data_types=args.types,
            symbols=args.symbols,
            other_codes=args.other,
            config=cfg,
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            show_progress=not args.no_progress,
        )
        print(
            f"[xdxr] {st.db_path}/{st.table_name}: "
            f"targets={st.target_symbols}, succeeded={st.succeeded_symbols}, "
            f"rows={st.rows_written}, failed={len(st.failed_symbols)}, "
            f"耗时={format_duration(st.elapsed_seconds)}"
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
