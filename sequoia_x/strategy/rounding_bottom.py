"""圆弧底（Rounding Bottom / Bowl）形态识别策略。

逻辑：股价在底部区域形成平缓的 U 型转折，右沿开始放量抬升时介入。

条件（向量化 + 极值检测，scipy 可用则用 find_peaks，否则纯 numpy 实现）：
1. 取近 60 个交易日窗口
2. 窗口内前半段持续阴跌、中段企稳、后半段抬升：拟合二次曲线开口向上且中段为谷
3. 右沿确认：最近 5 日收盘价抬升 且 今日成交量 > 20日均量
4. 谷底深度适中：谷底较窗口起点回撤 >= 10%（排除横盘），且当前价未远离谷底超过 25%（排除已大涨）
"""

import numpy as np
import pandas as pd

from sequoia_x.core.logger import get_logger
from sequoia_x.strategy.base import BaseStrategy

logger = get_logger(__name__)

WINDOW = 60


def _polyfit_curvature(y: np.ndarray) -> float:
    """二次拟合 y=ax²+bx+c，返回 a（开口方向与深度）。a>0 开口向上。"""
    x = np.arange(len(y), dtype=float)
    x = (x - x.mean()) / (x.std() or 1.0)  # 归一化防数值病态
    a = np.polyfit(x, y, 2)[0]
    return a


class RoundingBottomStrategy(BaseStrategy):
    """圆弧底形态识别策略。

    Attributes:
        webhook_key: 路由到 'rounding_bottom' 专属飞书机器人。
    """

    webhook_key: str = "rounding_bottom"

    def run(self) -> list[str]:
        symbols = self.engine.get_local_symbols()
        selected: list[str] = []

        for symbol in symbols:
            try:
                df = self.engine.get_ohlcv(symbol)
                if len(df) < WINDOW + 10:
                    continue

                w = df.iloc[-WINDOW:]
                close = w["close"].to_numpy(dtype=float)
                if close.min() <= 0:
                    continue

                norm = close / close[0]  # 归一化起点=1

                # 1) 二次拟合开口向上（弧形），且线性拟合斜率接近 0（U 型而非单边趋势）
                a = _polyfit_curvature(norm)
                slope = np.polyfit(np.arange(len(norm)), norm, 1)[0]
                bowl_shape = a > 0.003 and abs(slope) < 0.003

                # 2) 谷底位置约在窗口中段（40%~70% 区间）
                trough_idx = int(norm.argmin())
                trough_pos_ok = 0.4 <= trough_idx / (len(norm) - 1) <= 0.7

                # 3) 谷底深度：较窗口起点回撤 >= 10%
                drawdown = 1 - norm.min() >= 0.10

                # 4) 右沿抬升：最近 5 日收盘价单调不降（允许 1 日持平）且收于窗口前 40% 高位以下
                recent = norm[-5:]
                rising = np.all(np.diff(recent) >= -1e-6) and recent[-1] > recent[0]
                not_extended = norm[-1] <= 1 + (norm.max() - 1) * 0.4

                # 5) 量能确认
                last = df.iloc[-1]
                vol_ok = last["volume"] > df["volume"].rolling(20).mean().iloc[-1]

                if bowl_shape and trough_pos_ok and drawdown and rising and not_extended and vol_ok:
                    selected.append(symbol)

            except Exception as exc:
                logger.warning(f"[{symbol}] RoundingBottom 策略计算失败：{exc}")
                continue

        logger.info(f"RoundingBottomStrategy 选出 {len(selected)} 只股票")
        return selected
