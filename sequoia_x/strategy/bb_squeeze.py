"""布林带收窄突破策略（Bollinger Squeeze）。

逻辑：波动率极度收缩（带口收窄）后的向上突破，往往伴随趋势行情启动。

条件（全部向量化）：
1. 收缩判定：昨日带宽 (upper-lower)/middle 处于近 N 日最低的 20% 分位
2. 突破判定：今日收盘价上穿昨日布林上轨
3. 放量确认：今日成交量 > 20 日均量
4. 中轨向上：20日均线今日值 > 昨日值（避免下坠通道中的假突破）
"""

import pandas as pd

from sequoia_x.core.logger import get_logger
from sequoia_x.strategy.base import BaseStrategy

logger = get_logger(__name__)


class BollingerSqueezeStrategy(BaseStrategy):
    """布林带收窄突破策略。

    Attributes:
        webhook_key: 路由到 'bb_squeeze' 专属飞书机器人。
    """

    webhook_key: str = "bb_squeeze"

    def run(self) -> list[str]:
        symbols = self.engine.get_local_symbols()
        selected: list[str] = []

        for symbol in symbols:
            try:
                df = self.engine.get_ohlcv(symbol)
                if len(df) < 40:
                    continue

                close = df["close"]
                mid = close.rolling(20).mean()
                std = close.rolling(20).std()
                upper = mid + 2 * std
                lower = mid - 2 * std
                bandwidth = (upper - lower) / mid

                df["mid"], df["upper"], df["bw"] = mid, upper, bandwidth
                last, prev = df.iloc[-1], df.iloc[-2]

                # 收缩：昨日带宽是近 40 日（含昨日）里最低 20% 分位
                bw_window = df["bw"].iloc[-41:-1].dropna()
                squeeze = len(bw_window) >= 30 and prev["bw"] <= bw_window.quantile(0.2)

                breakout = last["close"] > prev["upper"]
                vol_ok = last["volume"] > df["volume"].rolling(20).mean().iloc[-1]
                mid_up = last["mid"] > df["mid"].iloc[-2]

                if squeeze and breakout and vol_ok and mid_up:
                    selected.append(symbol)

            except Exception as exc:
                logger.warning(f"[{symbol}] BollingerSqueeze 策略计算失败：{exc}")
                continue

        logger.info(f"BollingerSqueezeStrategy 选出 {len(selected)} 只股票")
        return selected
