"""数据引擎模块：负责 SQLite 行情数据存储与 baostock 增量同步。"""

import os
import sqlite3
from pathlib import Path

import pandas as pd

from sequoia_x.core.config import Settings
from sequoia_x.core.logger import get_logger

logger = get_logger(__name__)


_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS stock_daily (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol   TEXT    NOT NULL,
    date     TEXT    NOT NULL,
    open     REAL,
    high     REAL,
    low      REAL,
    close    REAL,
    volume   REAL,
    turnover REAL,
    UNIQUE (symbol, date)
);
"""

_CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_symbol_date ON stock_daily (symbol, date);
"""


def _bs_fetch_batch(tasks: list) -> list:
    """多进程 worker：独立 login，批量拉取 baostock 数据。"""
    import baostock as bs
    bs.login()
    results = []
    for symbol, bs_code, start, end in tasks:
        rs = bs.query_history_k_data_plus(
            bs_code,
            "date,open,high,low,close,volume,amount",
            start_date=start,
            end_date=end,
            frequency="d",
            adjustflag="1",  # 后复权
        )
        if rs.error_code != "0":
            continue
        while rs.next():
            results.append([symbol] + rs.get_row_data())
    bs.logout()
    return results


class DataEngine:
    """行情数据引擎，负责 SQLite 存储和 baostock 数据同步。"""

    def __init__(self, settings: Settings) -> None:
        self.db_path: str = settings.db_path
        self.start_date: str = settings.start_date
        self._init_db()

    def _init_db(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(_CREATE_TABLE_SQL)
            conn.execute(_CREATE_INDEX_SQL)
            conn.commit()
        logger.info(f"数据库初始化完成：{self.db_path}")

    def _get_last_date(self, symbol: str) -> str | None:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT MAX(date) FROM stock_daily WHERE symbol = ?",
                (symbol,),
            ).fetchone()
        return row[0] if row and row[0] else None

    def get_ohlcv(self, symbol: str) -> pd.DataFrame:
        with sqlite3.connect(self.db_path) as conn:
            df = pd.read_sql(
                "SELECT * FROM stock_daily WHERE symbol = ? ORDER BY date",
                conn,
                params=(symbol,),
            )
        return df

    @staticmethod
    def _to_baostock_code(symbol: str) -> str:
        """将纯数字代码转为 baostock 格式：6/9开头 -> sh，其余 -> sz。"""
        prefix = "sh" if symbol.startswith(("6", "9")) else "sz"
        return f"{prefix}.{symbol}"

    def is_trading_day(self, day: str | None = None) -> bool:
        """判断某日(默认今天)是否为 A 股交易日，基于同花顺交易日历。

        周末/法定假日返回 False，调用方据此跳过拉取与推送。
        日历获取失败时保守返回 True（按原逻辑照常运行）。
        """
        import json
        import subprocess
        import tempfile

        from datetime import date as _date
        from datetime import datetime as _datetime

        if day is None:
            day = _date.today().strftime("%Y%m%d")
        day_compact = day.replace("-", "")

        # 周末快速排除（法定假日仍需日历）
        try:
            if _datetime.strptime(day_compact, "%Y%m%d").weekday() >= 5:
                return False
        except ValueError:
            return False

        cli = r"C:\Users\mrdun\AppData\Roaming\npm\hithink-finance.cmd"
        if not Path(cli).exists():
            return True
        try:
            out = os.path.join(tempfile.gettempdir(), "seqoia_calendar.json")
            subprocess.run(
                [cli, "market", "calendar", "--output", out, "--format", "json"],
                capture_output=True, timeout=60,
            )
            with open(out, encoding="utf-8") as f:
                items = json.load(f)["data"]["item"]
            trading_days = {it["date"] for it in items}
            return day_compact in trading_days
        except Exception as exc:
            logger.warning(f"交易日历获取失败，保守按交易日处理: {exc}")
            return True

    # ── 数据同步 ──

    def sync_today_bulk(self) -> int:
        """单连接顺序拉取增量数据（后复权），写入 SQLite。

        注：原实现用 multiprocessing.Pool，在 Windows 计划任务等非交互
        会话下子进程句柄复制会报 PermissionError(WinError 5) 而全灭。
        baostock 连接是模块级全局单例，多线程会串包，因此改为单连接
        顺序拉取 + 失败重试（与 backfill 同款容错）。每日增量仅约 5212
        行，顺序拉取耗时可接受。
        """
        import time
        from datetime import date, timedelta

        import baostock as bs

        today_str = date.today().strftime("%Y-%m-%d")

        tasks = []
        with sqlite3.connect(self.db_path) as conn:
            rows = conn.execute(
                "SELECT symbol, MAX(date) FROM stock_daily GROUP BY symbol"
            ).fetchall()

        if not rows:
            logger.warning("本地无股票数据，请先执行 --backfill")
            return 0

        for symbol, last_date in rows:
            if last_date and last_date >= today_str:
                continue
            start = today_str
            if last_date:
                start = (date.fromisoformat(last_date) + timedelta(days=1)).strftime("%Y-%m-%d")
            tasks.append((symbol, self._to_baostock_code(symbol), start, today_str))

        if not tasks:
            logger.info("所有股票已是最新，无需更新")
            return 0

        logger.info(f"需要更新 {len(tasks)} 只股票，单连接顺序拉取...")

        lg = bs.login()
        if lg.error_code != "0":
            logger.error(f"baostock 登录失败: {lg.error_msg}")
            return 0

        max_retries = 3
        all_rows: list[list] = []
        failed = 0
        try:
            for i, (symbol, bs_code, start, end) in enumerate(tasks):
                rows_i: list[list] = []
                query_ok = False
                for attempt in range(max_retries):
                    try:
                        rs = bs.query_history_k_data_plus(
                            bs_code,
                            "date,open,high,low,close,volume,amount",
                            start_date=start,
                            end_date=end,
                            frequency="d",
                            adjustflag="1",  # 后复权
                        )
                        if rs.error_code != "0":
                            raise RuntimeError(rs.error_msg)
                        rows_i = []
                        while rs.next():
                            rows_i.append([symbol] + rs.get_row_data())
                        query_ok = True
                        break
                    except Exception as exc:
                        if attempt < max_retries - 1:
                            wait = 2 ** (attempt + 1)
                            logger.warning(f"[{symbol}] 第{attempt + 1}次失败: {exc}，{wait}s 后重试")
                            time.sleep(wait)
                            bs.logout()
                            time.sleep(1)
                            bs.login()
                        else:
                            logger.warning(f"[{symbol}] {max_retries}次重试均失败，跳过")

                if not query_ok:
                    failed += 1
                    continue
                all_rows.extend(rows_i)

                if (i + 1) % 1000 == 0:
                    logger.info(f"已拉取 {i + 1}/{len(tasks)}，失败 {failed}")
        finally:
            bs.logout()

        if not all_rows:
            logger.info("无新数据（可能非交易日）")
            return 0

        df = pd.DataFrame(all_rows, columns=["symbol", "date", "open", "high", "low", "close", "volume", "turnover"])
        for col in ["open", "high", "low", "close", "volume", "turnover"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df = df.dropna(subset=["close"])
        df = df[df["volume"] > 0]

        count = len(df)
        with sqlite3.connect(self.db_path) as conn:
            for d in df["date"].unique().tolist():
                conn.execute("DELETE FROM stock_daily WHERE date = ?", (d,))
            df.to_sql("stock_daily", conn, if_exists="append", index=False, method="multi", chunksize=500)
            conn.commit()

        logger.info(f"sync_today_bulk: 写入 {count} 条数据")
        return count

    def sync_today_hithink(self) -> int:
        """fallback 数据源：通过 hithink-finance CLI 全市场快照补最新交易日数据。

        baostock 被拉黑/不可用时使用。快照只有当日数据，无法补历史断档；
        历史断档仍需 baostock 恢复后由 sync_today_bulk/backfill 补齐。
        """
        import json
        import subprocess
        import tempfile

        from datetime import date

        cli = r"C:\Users\mrdun\AppData\Roaming\npm\hithink-finance.cmd"
        if not Path(cli).exists():
            logger.error("hithink-finance CLI 不存在，fallback 失败")
            return 0

        today_str = date.today().strftime("%Y-%m-%d")
        tmpdir = tempfile.mkdtemp(prefix="seqoia_ths_")
        all_items: list[dict] = []
        offset, limit = 0, 500
        try:
            while True:
                out = os.path.join(tmpdir, f"page_{offset}.json")
                subprocess.run(
                    [cli, "market", "snapshot", "--limit", str(limit),
                     "--offset", str(offset), "--output", out, "--format", "json"],
                    capture_output=True, timeout=90,
                )
                with open(out, encoding="utf-8") as f:
                    data = json.load(f)["data"]
                items = data.get("item") or []
                all_items.extend(items)
                if len(items) < limit:
                    break
                offset += limit
        except Exception as exc:
            logger.error(f"hithink 快照拉取失败: {exc}")
            return 0

        if not all_items:
            logger.info("hithink 快照为空（可能非交易日）")
            return 0

        rows = []
        for it in all_items:
            ticker = str(it.get("ticker", ""))
            if not ticker or not it.get("last_price"):
                continue
            # 过滤：只留沪深 A 股（6/9 开头=沪, 0/3 开头=深），排除北交所 4/8 开头以保持与 baostock 口径一致
            if not ticker.startswith(("6", "9", "0", "3")):
                continue
            rows.append([
                ticker, today_str,
                it.get("open_price"), it.get("high_price"), it.get("low_price"),
                it.get("last_price"), it.get("volume"), it.get("turnover"),
            ])

        if not rows:
            logger.info("hithink 快照无有效 A 股数据")
            return 0

        df = pd.DataFrame(rows, columns=["symbol", "date", "open", "high", "low", "close", "volume", "turnover"])
        for col in ["open", "high", "low", "close", "volume", "turnover"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df = df.dropna(subset=["close"])
        df = df[df["volume"] > 0]

        count = len(df)
        with sqlite3.connect(self.db_path) as conn:
            for d in df["date"].unique().tolist():
                conn.execute("DELETE FROM stock_daily WHERE date = ?", (d,))
            df.to_sql("stock_daily", conn, if_exists="append", index=False, method="multi", chunksize=500)
            conn.commit()

        logger.info(f"sync_today_hithink: 写入 {count} 条数据")
        return count

    def backfill(self, symbols: list[str]) -> None:
        """通过 baostock 批量回填历史日 K 线数据（后复权）。

        容错机制：
        - 单只股票失败自动重试 3 次，间隔递增（2s/4s/8s）
        - 每 200 只股票自动重连 baostock（防止长连接超时）
        - 已入库的自动 skip，中断后可重跑续传
        """
        import time
        from datetime import date, timedelta

        import baostock as bs

        today_str = date.today().strftime("%Y-%m-%d")
        max_retries = 3
        reconnect_interval = 200  # 每处理 N 只股票重连一次

        def _login():
            lg = bs.login()
            if lg.error_code != "0":
                logger.error(f"baostock 登录失败: {lg.error_msg}")
                return False
            return True

        if not _login():
            return

        success = 0
        skipped = 0
        failed = 0
        since_reconnect = 0

        try:
            for i, symbol in enumerate(symbols):
                last_date = self._get_last_date(symbol)
                if last_date and last_date >= today_str:
                    skipped += 1
                    if (i + 1) % 500 == 0:
                        logger.info(
                            f"已处理 {i + 1}/{len(symbols)}，"
                            f"成功 {success} 跳过 {skipped} 失败 {failed}"
                        )
                    continue

                # 定期重连，防止长连接超时
                since_reconnect += 1
                if since_reconnect >= reconnect_interval:
                    bs.logout()
                    time.sleep(1)
                    if not _login():
                        logger.error("重连失败，终止回填")
                        return
                    since_reconnect = 0

                start = last_date or self.start_date
                if last_date:
                    start = (date.fromisoformat(last_date) + timedelta(days=1)).strftime("%Y-%m-%d")

                bs_code = self._to_baostock_code(symbol)

                # 带重试的查询
                rows = []
                query_ok = False
                for attempt in range(max_retries):
                    try:
                        rs = bs.query_history_k_data_plus(
                            bs_code,
                            "date,open,high,low,close,volume,amount",
                            start_date=start,
                            end_date=today_str,
                            frequency="d",
                            adjustflag="1",  # 后复权
                        )

                        if rs.error_code != "0":
                            raise RuntimeError(rs.error_msg)

                        rows = []
                        while rs.next():
                            rows.append(rs.get_row_data())
                        query_ok = True
                        break

                    except Exception as exc:
                        if attempt < max_retries - 1:
                            wait = 2 ** (attempt + 1)
                            logger.warning(
                                f"[{symbol}] 第{attempt + 1}次失败: {exc}，{wait}s 后重试"
                            )
                            time.sleep(wait)
                            # 重连 baostock
                            bs.logout()
                            time.sleep(1)
                            _login()
                        else:
                            logger.warning(f"[{symbol}] {max_retries}次重试均失败，跳过")

                if not query_ok:
                    failed += 1
                    continue

                if not rows:
                    skipped += 1
                    continue

                df = pd.DataFrame(rows, columns=rs.fields)
                for col in ["open", "high", "low", "close", "volume", "amount"]:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
                df = df.dropna(subset=["close"])
                df = df[df["volume"] > 0]

                if df.empty:
                    skipped += 1
                    continue

                df["symbol"] = symbol
                df = df.rename(columns={"amount": "turnover"})
                df = df[["symbol", "date", "open", "high", "low", "close", "volume", "turnover"]]

                try:
                    with sqlite3.connect(self.db_path) as conn:
                        df.to_sql(
                            "stock_daily", conn, if_exists="append",
                            index=False, method="multi", chunksize=500,
                        )
                except sqlite3.IntegrityError:
                    pass

                success += 1

                if (i + 1) % 500 == 0:
                    logger.info(
                        f"已处理 {i + 1}/{len(symbols)}，"
                        f"成功 {success} 跳过 {skipped} 失败 {failed}"
                    )

        finally:
            bs.logout()

        logger.info(f"回填完成 — 成功: {success} | 跳过: {skipped} | 失败: {failed}")

    # ── 股票列表 ──

    def get_all_symbols(self) -> list[str]:
        """通过 baostock 获取全市场 A 股代码列表。"""
        import baostock as bs

        lg = bs.login()
        if lg.error_code != "0":
            logger.error(f"baostock 登录失败: {lg.error_msg}")
            return []

        try:
            rs = bs.query_stock_basic(code_name="", code="")
            symbols = []
            while rs.next():
                row = rs.get_row_data()
                code = row[0]           # "sh.600000" or "sz.000001"
                status = row[4]         # "1" = 上市
                stock_type = row[5]     # "1" = 股票
                if status == "1" and stock_type == "1":
                    symbols.append(code.split(".")[1])  # 提取纯数字代码
            logger.info(f"获取股票列表完成，共 {len(symbols)} 只")
            return symbols
        except Exception as e:
            logger.error(f"获取股票列表失败: {e}")
            return []
        finally:
            bs.logout()

    def get_local_symbols(self) -> list[str]:
        with sqlite3.connect(self.db_path) as conn:
            rows = conn.execute(
                "SELECT DISTINCT symbol FROM stock_daily"
            ).fetchall()
        return [row[0] for row in rows]
