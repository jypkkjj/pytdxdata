"""tdx_ddb 命令行入口：建表、同步代码表、同步历史/增量 K 线。"""
from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Sequence

from ._progress import format_duration
from .config import PERIOD_MAP, VALID_DATA_TYPES, DdbConfig
from .fundamentals import (
    save_block_members,
    save_boards,
    save_finance_snapshot,
    save_financial_reports,
    save_index_members,
    save_industry_history,
)
from .history_bar import save_history_bar
from .market_data import (
    save_auction,
    save_capital_flow,
    save_daily_snapshot,
    save_index_trade_stats,
    save_minutes,
    save_ticks,
    save_unusual,
)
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
        "--include-futures",
        action="store_true",
        help="同时创建衍生品周期表 fut_<period>（含 settle/position）",
    )
    p_init.add_argument(
        "--include-extra",
        action="store_true",
        help="同时创建逐笔/竞价/分时/资金流/快照/财务/板块行业/异动/指数统计表",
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
    p_bars.add_argument("--symbols", nargs="+", default=None, help="显式指定标的代码（如 hk00700 usAAPL cffex:IFL0）")
    p_bars.add_argument("--markets", nargs="+", default=None, help="按市场拉取（如 sh sz hk us cffex）")
    p_bars.add_argument("--normalize-vol", action="store_true", help="将港股主板/转债等 vol 折算为股/张")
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

    for cmd_name, desc in (
        ("ticks", "下载 get_ticks 逐笔成交写入 dfs://tdx_tick.ticks"),
        ("auction", "下载 get_auction 集合竞价写入 dfs://tdx_tick.auction"),
        ("minutes", "下载 get_minutes 分时写入 dfs://tdx_min.minutes"),
        ("capital-flow", "下载 get_capital_flow 资金流写入 dfs://tdx_day.capital_flow"),
        ("snapshot", "下载 get_snapshot 快照写入 dfs://tdx_day.daily_snapshot"),
        ("finance", "下载 get_finance 财务快照写入 dfs://tdx_meta.finance_snapshot"),
    ):
        p = sub.add_parser(cmd_name, help=desc)
        p.add_argument("--types", nargs="+", default=["stock"], choices=list(VALID_DATA_TYPES))
        p.add_argument("--symbols", nargs="+", default=None)
        p.add_argument("--date", default=None, help="指定日期 YYYY-MM-DD / YYYYMMDD")
        p.add_argument("--batch-size", type=int, default=100)
        if cmd_name in ("ticks", "minutes"):
            p.add_argument("--markets", nargs="+", default=None)
        if cmd_name == "ticks":
            p.add_argument("--normalize-vol", action="store_true")

    p_fr = sub.add_parser("financial-reports", help="增量下载专业历史财报 gpcw 写入 financial_reports")
    p_fr.add_argument("--files", nargs="+", default=None, help="指定 gpcw 文件名")
    p_fr.add_argument("--limit-files", type=int, default=None, help="仅同步最新 N 期")
    p_fr.add_argument("--force", action="store_true", help="忽略 MD5 强制重刷")

    p_ind = sub.add_parser("industry", help="下载行业分类 tdxhy.cfg 写入 industry_history")
    p_ind.add_argument("--date", default=None)

    p_blk = sub.add_parser("blocks", help="下载板块文件 block_*.dat 写入 block_members")
    p_blk.add_argument("--files", nargs="+", default=["block_zs.dat", "block_gn.dat", "block_fg.dat"])
    p_blk.add_argument("--date", default=None)

    p_brd = sub.add_parser("boards", help="下载板块快照写入 boards")
    p_brd.add_argument("--kinds", nargs="+", default=["industry", "concept", "style"])
    p_brd.add_argument("--date", default=None)

    p_idxm = sub.add_parser("index-members", help="下载指数成分股写入 index_members")
    p_idxm.add_argument("--indexes", nargs="+", default=["sh000016", "sh000300", "sh000905", "sh000852"])
    p_idxm.add_argument("--date", default=None)

    p_un = sub.add_parser("unusual", help="下载市场异动写入 unusual_events")
    p_un.add_argument("--market", default="all")
    p_un.add_argument("--date", default=None)

    p_ist = sub.add_parser("index-trade-stats", help="汇总指数成分分钟笔数写入 index_trade_stats")
    p_ist.add_argument("--indexes", nargs="+", default=["sh000016", "sh000300"])
    p_ist.add_argument("--date", default=None)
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
            include_futures=args.include_futures,
            include_extra=args.include_extra,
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
            symbols=args.symbols,
            markets=args.markets,
            mode=args.mode,
            start_date=args.start_date,
            end_date=args.end_date,
            other_codes=args.other,
            adjust=args.adjust,
            normalize_vol=args.normalize_vol,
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

    extra_dispatch = {
        "ticks": lambda: save_ticks(
            symbols=args.symbols, data_types=args.types, markets=args.markets,
            date=args.date, normalize_vol=args.normalize_vol, batch_size=args.batch_size,
            config=cfg, show_progress=not args.no_progress,
        ),
        "auction": lambda: save_auction(
            symbols=args.symbols, data_types=args.types, date=args.date,
            batch_size=args.batch_size, config=cfg, show_progress=not args.no_progress,
        ),
        "minutes": lambda: save_minutes(
            symbols=args.symbols, data_types=args.types, markets=args.markets,
            date=args.date, batch_size=args.batch_size, config=cfg, show_progress=not args.no_progress,
        ),
        "capital-flow": lambda: save_capital_flow(
            symbols=args.symbols, data_types=args.types, date=args.date,
            batch_size=args.batch_size, config=cfg, show_progress=not args.no_progress,
        ),
        "snapshot": lambda: save_daily_snapshot(
            symbols=args.symbols, data_types=args.types, date=args.date,
            batch_size=args.batch_size, config=cfg, show_progress=not args.no_progress,
        ),
        "finance": lambda: save_finance_snapshot(
            symbols=args.symbols, data_types=args.types, date=args.date,
            batch_size=args.batch_size, config=cfg, show_progress=not args.no_progress,
        ),
        "financial-reports": lambda: save_financial_reports(
            filenames=args.files, limit_files=args.limit_files, force=args.force,
            config=cfg, show_progress=not args.no_progress,
        ),
        "industry": lambda: save_industry_history(date=args.date, config=cfg),
        "blocks": lambda: save_block_members(args.files, date=args.date, config=cfg),
        "boards": lambda: save_boards(args.kinds, date=args.date, config=cfg),
        "index-members": lambda: save_index_members(args.indexes, date=args.date, config=cfg),
        "unusual": lambda: save_unusual(args.market, date=args.date, config=cfg),
        "index-trade-stats": lambda: save_index_trade_stats(args.indexes, date=args.date, config=cfg),
    }
    if args.command in extra_dispatch:
        st = extra_dispatch[args.command]()
        print(
            f"[{st.dataset}] {st.db_path}/{st.table_name}: "
            f"targets={st.target_count}, rows={st.rows_written}, "
            f"failed={len(st.failed_items)}, 耗时={format_duration(st.elapsed_seconds)}"
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
