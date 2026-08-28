"""双均线金叉 + MACD 共振选股策略。

条件（全部向量化）：
1. 5日均线上穿20日均线（金叉，与 MaVolume 区别：不要求放量，改为 MACD 确认）
2. MACD 快线(DIF)上穿慢线(DEA)（MACD 金叉），或 DIF/DEA 已在零轴上方多头
3. 收盘价站上 20 日均线（趋势过滤）
"""

import pandas as pd

from sequoia_x.core.logger import get_logger
from sequoia_x.strategy.base import BaseStrategy

logger = get_logger(__name__)


def _macd(close: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> tuple[pd.Series, pd.Series, pd.Series]:
    """标准 MACD：EMA12-EMA26=DIF, DIF 的 EMA9=DEA, 2*(DIF-DEA)=MACD柱。"""
    ema_fast = close.ewm(span=fast, adjust=False).mean()
    ema_slow = close.ewm(span=slow, adjust=False).mean()
    dif = ema_fast - ema_slow
    dea = dif.ewm(span=signal, adjust=False).mean()
    return dif, dea, 2 * (dif - dea)


class MaMacdStrategy(BaseStrategy):
    """双均线金叉 + MACD 共振策略。

    Attributes:
        webhook_key: 路由到 'ma_macd' 专属飞书机器人。
    """

    webhook_key: str = "ma_macd"

    def run(self) -> list[str]:
        symbols = self.engine.get_local_symbols()
        selected: list[str] = []

        for symbol in symbols:
            try:
                df = self.engine.get_ohlcv(symbol)
                if len(df) < 35:
                    continue

                close = df["close"]
                df["ma5"] = close.rolling(5).mean()
                df["ma20"] = close.rolling(20).mean()
                dif, dea, _bar = _macd(close)
                df["dif"], df["dea"] = dif, dea

                last = df.iloc[-1]
                prev = df.iloc[-2]

                ma_cross = prev["ma5"] < prev["ma20"] and last["ma5"] > last["ma20"]
                macd_cross = prev["dif"] < prev["dea"] and last["dif"] > last["dea"]
                macd_bullish = last["dif"] > 0 and last["dea"] > 0
                above_ma20 = last["close"] > last["ma20"]

                if ma_cross and (macd_cross or macd_bullish) and above_ma20:
                    selected.append(symbol)

            except Exception as exc:
                logger.warning(f"[{symbol}] MaMacd 策略计算失败：{exc}")
                continue

        logger.info(f"MaMacdStrategy 选出 {len(selected)} 只股票")
        return selected
