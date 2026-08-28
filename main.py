"""Sequoia-X V2 主程序入口。

两种运行模式：
  python main.py               # 日常模式：8进程增量补数据 + 跑策略 + 飞书推送（2~3分钟）
  python main.py --backfill    # 回填模式：baostock 拉全市场历史K线（首次/补数据用，约12分钟）
"""

import argparse
import sys
from dotenv import load_dotenv
load_dotenv()

from datetime import date

import socket
socket.setdefaulttimeout(10.0)

from sequoia_x.core.config import get_settings
from sequoia_x.core.logger import get_logger
from sequoia_x.data.engine import DataEngine
from sequoia_x.notify.feishu import FeishuNotifier
from sequoia_x.strategy.base import BaseStrategy
from sequoia_x.strategy.high_tight_flag import HighTightFlagStrategy
from sequoia_x.strategy.limit_up_shakeout import LimitUpShakeoutStrategy
from sequoia_x.strategy.ma_volume import MaVolumeStrategy
from sequoia_x.strategy.turtle_trade import TurtleTradeStrategy
from sequoia_x.strategy.uptrend_limit_down import UptrendLimitDownStrategy
from sequoia_x.strategy.rps_breakout import RpsBreakoutStrategy
from sequoia_x.strategy.private_placement import PrivatePlacementStrategy
from sequoia_x.strategy.ma_macd import MaMacdStrategy
from sequoia_x.strategy.bb_squeeze import BollingerSqueezeStrategy
from sequoia_x.strategy.rounding_bottom import RoundingBottomStrategy


def main() -> None:
    parser = argparse.ArgumentParser(description="Sequoia-X V2 选股系统")
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="回填模式：通过 baostock 拉取全市场历史 K 线（约12分钟）",
    )
    args = parser.parse_args()

    try:
        # 1. 初始化配置
        settings = get_settings()

        # 2. 初始化日志
        logger = get_logger(__name__)
        logger.info("Sequoia-X V2 启动")

        # 3. 初始化数据引擎
        engine = DataEngine(settings)

        if args.backfill:
            # ── 回填模式：单线程保守拉历史 K 线，自动多轮重跑 ──
            logger.info("进入回填模式...")
            all_symbols = engine.get_all_symbols()
            engine.backfill(all_symbols)
            logger.info("Sequoia-X V2 回填模式运行完成")
            return

        # ── 交易日判断：周末/法定假日不拉取、不推送 ──
        if not engine.is_trading_day():
            logger.info("今日非交易日（周末/法定假日），跳过数据同步与推送")
            logger.info("Sequoia-X V2 运行完成")
            return

        # ── 日常模式：baostock 补最新交易日，失败则 fallback 同花顺快照 ──
        logger.info("开始拉取最新快照...")
        count = engine.sync_today_bulk()
        if count == 0:
            logger.warning("baostock 增量同步无数据，尝试同花顺 fallback...")
            count = engine.sync_today_hithink()
        logger.info(f"快照同步完成，写入 {count} 只股票")

        # 4. 策略列表（新增策略在此追加即可）
        strategies: list[BaseStrategy] = [
            MaVolumeStrategy(engine=engine, settings=settings),
            TurtleTradeStrategy(engine=engine, settings=settings),
            HighTightFlagStrategy(engine=engine, settings=settings),
            LimitUpShakeoutStrategy(engine=engine, settings=settings),
            UptrendLimitDownStrategy(engine=engine, settings=settings),
            RpsBreakoutStrategy(engine=engine, settings=settings),
            PrivatePlacementStrategy(engine=engine, settings=settings),
            MaMacdStrategy(engine=engine, settings=settings),
            BollingerSqueezeStrategy(engine=engine, settings=settings),
            RoundingBottomStrategy(engine=engine, settings=settings),
        ]

        notifier = FeishuNotifier(settings)

        # 5. 遍历策略：结果写入 selection_history 表（供看板读取）+ 推送飞书
        from datetime import datetime as _dt

        all_selections: list[tuple] = []
        for strategy in strategies:
            strategy_name = type(strategy).__name__
            logger.info(f"执行策略：{strategy_name}")

            selected: list[str] = strategy.run()
            logger.info(f"{strategy_name} 选出 {len(selected)} 只股票")

            today = date.today().strftime("%Y-%m-%d")
            for rank, sym in enumerate(selected, 1):
                all_selections.append((today, strategy_name, sym, rank, _dt.now().isoformat(timespec="seconds")))

            if selected:
                notifier.send(
                    symbols=selected,
                    strategy_name=strategy_name,
                    webhook_key=strategy.webhook_key,
                )
            else:
                logger.info(f"{strategy_name} 无选股结果，跳过推送")

        # 6. 持久化选股历史（SQLite 同库新表，看板直接读）
        if all_selections:
            import sqlite3 as _sq

            with _sq.connect(engine.db_path) as _conn:
                _conn.execute(
                    """CREATE TABLE IF NOT EXISTS selection_history (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        trade_date TEXT NOT NULL,
                        strategy TEXT NOT NULL,
                        symbol TEXT NOT NULL,
                        rank INTEGER NOT NULL,
                        created_at TEXT NOT NULL,
                        UNIQUE(trade_date, strategy, symbol)
                    )"""
                )
                _conn.executemany(
                    "INSERT OR REPLACE INTO selection_history "
                    "(trade_date, strategy, symbol, rank, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    all_selections,
                )
                _conn.commit()
            logger.info(f"选股历史已写入: {len(all_selections)} 条")

    except Exception:
        try:
            _logger = get_logger(__name__)
            _logger.exception("主流程发生未捕获异常，程序终止")
        except Exception:
            import traceback
            traceback.print_exc()
        sys.exit(1)

    logger.info("Sequoia-X V2 运行完成")


if __name__ == "__main__":
    main()
