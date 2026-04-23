import csv
import json
import math
import os
import socket
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

try:
    import ccxt  # optional
except ImportError:
    ccxt = None

try:
    import requests  # used for Telegram + proxy
except ImportError:
    requests = None


# ============================================================
# CONFIG
# ============================================================
SYMBOL = "BTC/USDT"
EXCHANGE_NAME = "binance"
POLL_SECONDS = 60
DEFAULT_LIMIT = 1200

# Strategy
TREND_EMA_FAST = 20
TREND_EMA_SLOW = 50
RSI_PERIOD = 14
ATR_PERIOD = 14
RISK_REWARD_1 = 1.5
RISK_REWARD_2 = 2.5
BASE_ATR_MULTIPLIER = 1.2
CONSOLIDATION_BARS = 5
CONSOLIDATION_ATR_FACTOR = 0.9
STRONG_CANDLE_BODY_RATIO = 0.65
STRONG_CANDLE_ATR_FACTOR = 1.8
STRONG_CANDLE_COOLDOWN_BARS = 3
VOLUME_SPIKE_MULTIPLIER = 1.5
ORDER_BLOCK_LOOKBACK = 30
MIN_CONFIRMATION_BUCKETS = 3

# Risk controls
ACCOUNT_EQUITY = 10_000.0
BASE_RISK_PER_TRADE = 0.01
MAX_RISK_PER_TRADE = 0.02
MAX_CONSECUTIVE_LOSSES = 4
MAX_DRAWDOWN_PCT = 0.08
PAUSE_BARS_AFTER_PROTECTION = 24
TRAILING_ATR_MULTIPLIER = 1.0

# Execution realism / backtest
FEE_RATE = 0.0004
SLIPPAGE_RATE = 0.0003
BACKTEST_LIMIT = 2500
RUN_BACKTEST = os.getenv("RUN_BACKTEST", "0") == "1"
BACKTEST_TIMEFRAME = os.getenv("BACKTEST_TIMEFRAME", "5m")

# Runtime
PAPER_MODE = True
BINANCE_PUBLIC_API = "https://api.binance.com/api/v3/klines"
RECONNECT_EVERY_LOOPS = 30
LOG_DIR = Path("logs")
SIGNAL_LOG_PATH = LOG_DIR / "signals.csv"
TRADE_LOG_PATH = LOG_DIR / "paper_trades.csv"
BACKTEST_LOG_PATH = LOG_DIR / "backtest_trades.csv"
NEWS_EVENTS_JSON = os.getenv("NEWS_EVENTS_JSON") or None

# Proxy
PROXY = os.getenv("PROXY") or None

# Telegram
TELEGRAM_TOKEN = "your-bot-token-here"
TELEGRAM_CHAT_ID = "your-chat-id-here"
TELEGRAM_ENABLED = False


# ============================================================
# DATA STRUCTURES
# ============================================================
@dataclass
class Signal:
    action: str
    confidence: str
    score: int
    entry: Optional[float]
    stop_loss: Optional[float]
    tp1: Optional[float]
    tp2: Optional[float]
    risk_pct: float
    position_size: float
    trailing_distance: Optional[float]
    reason: str
    rejected_reason: str = ""


@dataclass
class TradeResult:
    side: str
    entry_time: pd.Timestamp
    exit_time: pd.Timestamp
    entry_price: float
    exit_price: float
    stop_loss: float
    tp1: float
    tp2: float
    bars_held: int
    pnl: float
    pnl_pct: float
    r_multiple: float
    result: str
    reason: str


# ============================================================
# TELEGRAM
# ============================================================
def send_telegram(message: str) -> None:
    if not TELEGRAM_ENABLED:
        return
    if TELEGRAM_TOKEN == "your-bot-token-here" or TELEGRAM_CHAT_ID == "your-chat-id-here":
        print("[Telegram] Skipped: token/chat_id not configured")
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
    }

    try:
        if requests:
            proxies = {"http": PROXY, "https": PROXY} if PROXY else None
            resp = requests.post(url, json=payload, proxies=proxies, timeout=10)
            if not resp.ok:
                print(f"[Telegram] Failed: {resp.status_code} {resp.text}")
        else:
            data = json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as r:
                r.read()
    except Exception as exc:
        print(f"[Telegram] Error: {exc}")


def format_signal_message(signal: Signal, symbol: str) -> str:
    if signal.action == "WAIT":
        msg = f"WAIT {symbol}\n{signal.reason}"
        if signal.rejected_reason:
            msg += f"\nFiltered: {signal.rejected_reason}"
        return msg

    return (
        f"{signal.action} {symbol}\n"
        f"Confidence: {signal.confidence} (score {signal.score})\n"
        f"Entry: {signal.entry}\n"
        f"SL: {signal.stop_loss}\n"
        f"TP1: {signal.tp1}\n"
        f"TP2: {signal.tp2}\n"
        f"Risk%: {round(signal.risk_pct * 100, 2)}\n"
        f"Size: {round(signal.position_size, 6)}\n"
        f"Reason: {signal.reason}"
    )


# ============================================================
# CSV LOGGING
# ============================================================
def ensure_logs_dir() -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)


def append_csv_row(path: Path, fieldnames: List[str], row: Dict[str, object]) -> None:
    ensure_logs_dir()
    exists = path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not exists:
            writer.writeheader()
        writer.writerow(row)


def log_signal(signal: Signal, context: Dict[str, object]) -> None:
    row = {
        "timestamp": context.get("timestamp"),
        "symbol": SYMBOL,
        "action": signal.action,
        "confidence": signal.confidence,
        "score": signal.score,
        "entry": signal.entry,
        "stop_loss": signal.stop_loss,
        "tp1": signal.tp1,
        "tp2": signal.tp2,
        "risk_pct": signal.risk_pct,
        "position_size": signal.position_size,
        "trailing_distance": signal.trailing_distance,
        "regime": context.get("regime"),
        "volatility_state": context.get("volatility_state"),
        "bull_score": context.get("bull_score"),
        "bear_score": context.get("bear_score"),
        "reason": signal.reason,
        "rejected_reason": signal.rejected_reason,
    }
    append_csv_row(SIGNAL_LOG_PATH, list(row.keys()), row)


def log_trade(trade: TradeResult, path: Path = TRADE_LOG_PATH) -> None:
    row = {
        "side": trade.side,
        "entry_time": trade.entry_time,
        "exit_time": trade.exit_time,
        "entry_price": trade.entry_price,
        "exit_price": trade.exit_price,
        "stop_loss": trade.stop_loss,
        "tp1": trade.tp1,
        "tp2": trade.tp2,
        "bars_held": trade.bars_held,
        "pnl": trade.pnl,
        "pnl_pct": trade.pnl_pct,
        "r_multiple": trade.r_multiple,
        "result": trade.result,
        "reason": trade.reason,
    }
    append_csv_row(path, list(row.keys()), row)


# ============================================================
# HELPERS
# ============================================================
def normalize_symbol_for_binance(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def confidence_label(score: int) -> str:
    if score >= 7:
        return "High"
    if score >= 5:
        return "Medium"
    return "Low"


def safe_div(a: float, b: float) -> float:
    if b == 0:
        return 0.0
    return a / b


def map_side_to_sign(side: str) -> int:
    return 1 if side == "BUY" else -1


def safe_div_series(a: pd.Series, b: pd.Series) -> pd.Series:
    return a / b.replace(0, math.nan)


# ============================================================
# DATA QUALITY
# ============================================================
def validate_dataframe(df: pd.DataFrame, context: str, min_rows: int = 20) -> None:
    required = {"timestamp", "open", "high", "low", "close", "volume"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"{context}: missing columns {sorted(missing)}")
    if len(df) < min_rows:
        raise ValueError(f"{context}: not enough candles (need >= {min_rows}, got {len(df)})")


def sanitize_ohlcv(df: pd.DataFrame, context: str) -> pd.DataFrame:
    validate_dataframe(df, context, min_rows=10)

    out = df.copy()
    out = out.drop_duplicates(subset=["timestamp"]).sort_values("timestamp")

    for col in ["open", "high", "low", "close", "volume"]:
        out[col] = pd.to_numeric(out[col], errors="coerce")

    out = out.replace([math.inf, -math.inf], math.nan)
    out = out.dropna(subset=["timestamp", "open", "high", "low", "close", "volume"])

    # Remove broken candles
    out = out[(out["high"] >= out["low"]) & (out["volume"] >= 0)]
    out = out[(out["high"] >= out[["open", "close"]].max(axis=1))]
    out = out[(out["low"] <= out[["open", "close"]].min(axis=1))]

    if len(out) < 10:
        raise ValueError(f"{context}: too many bad rows after sanitation")

    # Outlier sanity: drop impossible single-bar jumps > 35%
    pct_jump = out["close"].pct_change().abs()
    out = out[(pct_jump.isna()) | (pct_jump < 0.35)]
    if len(out) < 10:
        raise ValueError(f"{context}: outlier cleanup removed too many rows")

    return out.reset_index(drop=True)


# ============================================================
# EXCHANGE CLIENT
# ============================================================
class BinancePublicClient:
    def fetch_ohlcv(self, symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT) -> List[List[float]]:
        params = {
            "symbol": normalize_symbol_for_binance(symbol),
            "interval": timeframe,
            "limit": limit,
        }
        url = f"{BINANCE_PUBLIC_API}?{urllib.parse.urlencode(params)}"

        last_exc = None
        for attempt in range(3):
            try:
                if requests and PROXY:
                    proxies = {"http": PROXY, "https": PROXY}
                    resp = requests.get(url, proxies=proxies, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
                    resp.raise_for_status()
                    payload = resp.json()
                else:
                    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
                    with urllib.request.urlopen(req, timeout=15) as response:
                        payload = json.loads(response.read().decode("utf-8"))

                if not isinstance(payload, list) or not payload:
                    raise RuntimeError("Unexpected Binance response format")

                rows = []
                for item in payload:
                    rows.append([
                        int(item[0]),
                        float(item[1]),
                        float(item[2]),
                        float(item[3]),
                        float(item[4]),
                        float(item[5]),
                    ])
                return rows

            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="ignore")
                raise RuntimeError(f"Binance HTTP error {exc.code}: {body}") from exc
            except urllib.error.URLError as exc:
                last_exc = exc
                if isinstance(exc.reason, socket.gaierror):
                    raise RuntimeError("DNS resolution failed for Binance. Use PROXY/VPN or switch network.") from exc
                time.sleep(2 ** attempt)
            except Exception as exc:
                last_exc = exc
                time.sleep(2 ** attempt)

        raise RuntimeError(f"Network error after retries: {last_exc}")


def get_exchange(name: str):
    if name.lower() != "binance":
        raise ValueError(f"Unsupported exchange: {name}")
    if ccxt is not None:
        proxies = {"http": PROXY, "https": PROXY} if PROXY else {}
        return ccxt.binance({"enableRateLimit": True, "proxies": proxies})
    return BinancePublicClient()


def refresh_exchange_client() -> object:
    return get_exchange(EXCHANGE_NAME)


exchange = refresh_exchange_client()


# ============================================================
# INDICATORS
# ============================================================
def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, math.nan)
    return (100 - (100 / (1 + rs))).fillna(50)


def atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.rolling(period, min_periods=period).mean()


def macd(close: pd.Series) -> Tuple[pd.Series, pd.Series, pd.Series]:
    ema_12 = close.ewm(span=12, adjust=False).mean()
    ema_26 = close.ewm(span=26, adjust=False).mean()
    m = ema_12 - ema_26
    signal = m.ewm(span=9, adjust=False).mean()
    hist = m - signal
    return m, signal, hist


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    out = sanitize_ohlcv(df, "add_indicators")
    out["ema_fast"] = out["close"].ewm(span=TREND_EMA_FAST, adjust=False).mean()
    out["ema_slow"] = out["close"].ewm(span=TREND_EMA_SLOW, adjust=False).mean()
    out["rsi"] = rsi(out["close"], RSI_PERIOD)
    out["atr"] = atr(out, ATR_PERIOD)
    out["atr_pct"] = safe_div_series(out["atr"], out["close"]) * 100
    out["hh_10"] = out["high"].rolling(10, min_periods=10).max()
    out["ll_10"] = out["low"].rolling(10, min_periods=10).min()
    out["vol_ma20"] = out["volume"].rolling(20, min_periods=20).mean()
    out["range"] = out["high"] - out["low"]
    out["body"] = (out["close"] - out["open"]).abs()
    out["body_ratio"] = safe_div_series(out["body"], out["range"].replace(0, math.nan)).fillna(0)
    m, ms, mh = macd(out["close"])
    out["macd"] = m
    out["macd_signal"] = ms
    out["macd_hist"] = mh
    out["support_20"] = out["low"].rolling(20, min_periods=20).min()
    out["resistance_20"] = out["high"].rolling(20, min_periods=20).max()
    return out


# ============================================================
# FETCH + RESAMPLE
# ============================================================
def fetch_ohlcv(symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT, client=None) -> pd.DataFrame:
    active_client = client or exchange
    try:
        rows = active_client.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    except Exception as exc:
        if not isinstance(active_client, BinancePublicClient):
            print(f"[Fetch] Primary client failed: {exc}. Falling back to public REST.")
            rows = BinancePublicClient().fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
        else:
            raise

    df = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
    return add_indicators(df)


def resample_ohlcv(df_5m: pd.DataFrame, rule: str) -> pd.DataFrame:
    raw = df_5m[["timestamp", "open", "high", "low", "close", "volume"]].copy()
    raw = raw.set_index("timestamp")
    agg = raw.resample(rule).agg(
        {
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }
    )
    agg = agg.dropna().reset_index()
    return add_indicators(agg)


def fetch_all_timeframes(symbol: str, client=None, limit: int = DEFAULT_LIMIT) -> Dict[str, pd.DataFrame]:
    df_5m = fetch_ohlcv(symbol, "5m", limit=limit, client=client)
    return {
        "5m": df_5m,
        "15m": resample_ohlcv(df_5m, "15min"),
        "1h": resample_ohlcv(df_5m, "1h"),
        "4h": resample_ohlcv(df_5m, "4h"),
    }


# ============================================================
# STRATEGY HELPERS
# ============================================================
def trend_bias(df: pd.DataFrame) -> str:
    # 4H resampled streams can be shorter than lower-timeframe streams.
    # Trend bias only needs a small recent window because EMA is EWM-based.
    validate_dataframe(df, "trend_bias", min_rows=10)
    last = df.iloc[-1]
    ema_gap = safe_div(abs(last["ema_fast"] - last["ema_slow"]), max(last["close"], 1e-9))
    if last["ema_fast"] > last["ema_slow"] and last["close"] > last["ema_fast"] and ema_gap > 0.001:
        return "bullish"
    if last["ema_fast"] < last["ema_slow"] and last["close"] < last["ema_fast"] and ema_gap > 0.001:
        return "bearish"
    return "range"


def market_regime(df_15m: pd.DataFrame) -> str:
    validate_dataframe(df_15m, "market_regime")
    last = df_15m.iloc[-1]
    atr_val = last["atr"] if pd.notna(last["atr"]) else 0.0
    ema_dist = abs(last["ema_fast"] - last["ema_slow"])
    if atr_val <= 0:
        return "range"
    ratio = ema_dist / atr_val
    if ratio >= 1.3:
        return "trend"
    return "chop"


def detect_breakout(df: pd.DataFrame) -> str:
    validate_dataframe(df, "detect_breakout")
    last = df.iloc[-1]
    prev = df.iloc[-2]
    if pd.notna(prev["hh_10"]) and last["close"] > prev["hh_10"]:
        return "bullish"
    if pd.notna(prev["ll_10"]) and last["close"] < prev["ll_10"]:
        return "bearish"
    return "none"


def candle_patterns(df: pd.DataFrame) -> Dict[str, str]:
    validate_dataframe(df, "candle_patterns")
    last = df.iloc[-1]
    prev = df.iloc[-2]

    bullish_engulf = (
        last["close"] > last["open"]
        and prev["close"] < prev["open"]
        and last["close"] > prev["open"]
        and last["open"] <= prev["close"]
    )
    bearish_engulf = (
        last["close"] < last["open"]
        and prev["close"] > prev["open"]
        and last["open"] >= prev["close"]
        and last["close"] < prev["open"]
    )

    upper_wick = last["high"] - max(last["open"], last["close"])
    lower_wick = min(last["open"], last["close"]) - last["low"]
    body = abs(last["close"] - last["open"])
    bullish_pin = lower_wick > body * 2 and upper_wick < body
    bearish_pin = upper_wick > body * 2 and lower_wick < body

    inside_bar = last["high"] <= prev["high"] and last["low"] >= prev["low"]

    direction = "none"
    if bullish_engulf or bullish_pin:
        direction = "bullish"
    elif bearish_engulf or bearish_pin:
        direction = "bearish"

    pattern = []
    if bullish_engulf:
        pattern.append("bullish_engulf")
    if bearish_engulf:
        pattern.append("bearish_engulf")
    if bullish_pin:
        pattern.append("bullish_pin")
    if bearish_pin:
        pattern.append("bearish_pin")
    if inside_bar:
        pattern.append("inside_bar")

    return {"direction": direction, "labels": ",".join(pattern) if pattern else "none", "inside_bar": "yes" if inside_bar else "no"}


def volume_spike(df: pd.DataFrame) -> bool:
    validate_dataframe(df, "volume_spike")
    last = df.iloc[-1]
    if pd.isna(last.get("vol_ma20", math.nan)):
        return False
    return last["volume"] >= last["vol_ma20"] * VOLUME_SPIKE_MULTIPLIER


def near_sr_zone(df: pd.DataFrame) -> str:
    validate_dataframe(df, "near_sr_zone")
    last = df.iloc[-1]
    atr_val = last["atr"] if pd.notna(last["atr"]) and last["atr"] > 0 else last["close"] * 0.002
    support = last.get("support_20", math.nan)
    resistance = last.get("resistance_20", math.nan)

    if pd.notna(support) and abs(last["close"] - support) <= atr_val * 0.6:
        return "support"
    if pd.notna(resistance) and abs(last["close"] - resistance) <= atr_val * 0.6:
        return "resistance"
    return "none"


def order_block_signal(df: pd.DataFrame) -> str:
    validate_dataframe(df, "order_block_signal")
    look = df.tail(ORDER_BLOCK_LOOKBACK).copy()
    if len(look) < 12:
        return "none"

    atr_mean = look["atr"].dropna().tail(10).mean()
    if pd.isna(atr_mean) or atr_mean <= 0:
        return "none"

    for i in range(len(look) - 6, 1, -1):
        candle = look.iloc[i]
        future = look.iloc[i + 1 : i + 4]
        impulse = future["close"].iloc[-1] - candle["close"]

        if candle["close"] < candle["open"] and impulse > atr_mean * 1.5:
            zone_low = candle["low"]
            zone_high = candle["high"]
            latest = look.iloc[-1]["close"]
            if zone_low <= latest <= zone_high * 1.01:
                return "bullish"

        if candle["close"] > candle["open"] and impulse < -atr_mean * 1.5:
            zone_low = candle["low"]
            zone_high = candle["high"]
            latest = look.iloc[-1]["close"]
            if zone_low * 0.99 <= latest <= zone_high:
                return "bearish"

    return "none"


def cooldown_filter(df_5m: pd.DataFrame) -> bool:
    validate_dataframe(df_5m, "cooldown_filter")
    lookback = min(STRONG_CANDLE_COOLDOWN_BARS + 1, len(df_5m))
    recent = df_5m.tail(lookback).iloc[:-1]
    if recent.empty:
        return False

    for _, row in recent.iterrows():
        atr_val = row["atr"] if pd.notna(row["atr"]) else 0
        if atr_val <= 0:
            continue
        strong = row["body_ratio"] >= STRONG_CANDLE_BODY_RATIO and row["range"] >= atr_val * STRONG_CANDLE_ATR_FACTOR
        if strong:
            return True
    return False


def consolidation_before_breakout(df_15m: pd.DataFrame) -> bool:
    validate_dataframe(df_15m, "consolidation_before_breakout")
    look = df_15m.tail(CONSOLIDATION_BARS + 1).iloc[:-1]
    if len(look) < CONSOLIDATION_BARS:
        return False
    atr_mean = look["atr"].dropna().mean()
    if pd.isna(atr_mean) or atr_mean <= 0:
        return False
    width = look["high"].max() - look["low"].min()
    return width <= atr_mean * CONSOLIDATION_ATR_FACTOR * CONSOLIDATION_BARS


def news_risk_active(ts: pd.Timestamp) -> bool:
    if not NEWS_EVENTS_JSON:
        return False
    path = Path(NEWS_EVENTS_JSON)
    if not path.exists():
        return False

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False

    events = payload.get("high_impact_events", [])
    for item in events:
        try:
            event_ts = pd.Timestamp(item).tz_convert("UTC") if pd.Timestamp(item).tzinfo else pd.Timestamp(item, tz="UTC")
        except Exception:
            continue
        if abs((ts - event_ts).total_seconds()) <= 60 * 45:
            return True
    return False


# ============================================================
# RISK CONTROLS
# ============================================================
class RiskGuard:
    def __init__(self) -> None:
        self.start_equity = ACCOUNT_EQUITY
        self.equity = ACCOUNT_EQUITY
        self.consecutive_losses = 0
        self.pause_bars_left = 0

    def update_after_trade(self, pnl: float) -> None:
        self.equity += pnl
        if pnl < 0:
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0

        drawdown = safe_div((self.start_equity - self.equity), self.start_equity)
        if self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES or drawdown >= MAX_DRAWDOWN_PCT:
            self.pause_bars_left = PAUSE_BARS_AFTER_PROTECTION

    def tick(self) -> None:
        if self.pause_bars_left > 0:
            self.pause_bars_left -= 1

    def trading_paused(self) -> bool:
        return self.pause_bars_left > 0


def volatility_state(last_row: pd.Series) -> str:
    atr_pct = float(last_row.get("atr_pct", 0.0) or 0.0)
    if atr_pct >= 1.2:
        return "high"
    if atr_pct <= 0.4:
        return "low"
    return "normal"


def dynamic_risk_pct(score: int, vol_state: str) -> float:
    conf_factor = min(max(score / 8.0, 0.45), 1.25)
    vol_factor = {"high": 0.6, "normal": 1.0, "low": 1.1}.get(vol_state, 1.0)
    risk_pct = BASE_RISK_PER_TRADE * conf_factor * vol_factor
    return min(max(risk_pct, 0.003), MAX_RISK_PER_TRADE)


def dynamic_atr_multiplier(regime: str, vol_state: str) -> float:
    regime_factor = 1.0 if regime == "trend" else 1.3
    vol_factor = {"high": 1.15, "normal": 1.0, "low": 0.95}.get(vol_state, 1.0)
    return BASE_ATR_MULTIPLIER * regime_factor * vol_factor


def build_trade_levels(
    side: str,
    entry: float,
    current_atr: float,
    score: int,
    regime: str,
    vol_state: str,
    equity: float,
) -> Tuple[float, float, float, float, float, float]:
    safe_atr = current_atr if pd.notna(current_atr) and current_atr > 0 else entry * 0.002
    atr_mult = dynamic_atr_multiplier(regime, vol_state)
    risk_distance = max(safe_atr * atr_mult, entry * 0.0015)

    if side == "BUY":
        sl = entry - risk_distance
        tp1 = entry + risk_distance * RISK_REWARD_1
        tp2 = entry + risk_distance * RISK_REWARD_2
    elif side == "SELL":
        sl = entry + risk_distance
        tp1 = entry - risk_distance * RISK_REWARD_1
        tp2 = entry - risk_distance * RISK_REWARD_2
    else:
        raise ValueError("side must be BUY or SELL")

    risk_pct = dynamic_risk_pct(score, vol_state)
    risk_amount = equity * risk_pct
    position_size = safe_div(risk_amount, risk_distance)
    trailing_dist = safe_atr * TRAILING_ATR_MULTIPLIER

    return (
        round(sl, 2),
        round(tp1, 2),
        round(tp2, 2),
        risk_pct,
        max(position_size, 0.0),
        round(trailing_dist, 2),
    )


# ============================================================
# SIGNAL ENGINE
# ============================================================
def analyze_market(data: Dict[str, pd.DataFrame], guard: RiskGuard) -> Tuple[Signal, Dict[str, object]]:
    required = {"5m", "15m", "1h", "4h"}
    missing = required - set(data.keys())
    if missing:
        raise ValueError(f"Missing timeframes: {sorted(missing)}")

    df_5m = data["5m"]
    df_15m = data["15m"]
    df_1h = data["1h"]
    df_4h = data["4h"]

    last_5m = df_5m.iloc[-1]
    last_15m = df_15m.iloc[-1]

    ts = pd.Timestamp(last_5m["timestamp"])
    regime = market_regime(df_15m)
    vol_state = volatility_state(last_15m)

    reasons: List[str] = []
    rejected: List[str] = []
    bull_score = 0
    bear_score = 0
    buckets_bull = set()
    buckets_bear = set()

    bias_4h = trend_bias(df_4h)
    bias_1h = trend_bias(df_1h)
    breakout_15m = detect_breakout(df_15m)
    patterns = candle_patterns(df_5m)
    sr = near_sr_zone(df_15m)
    ob = order_block_signal(df_15m)

    # Trend bucket
    if bias_4h == "bullish":
        bull_score += 2
        buckets_bull.add("trend")
        reasons.append("4H bullish trend")
    elif bias_4h == "bearish":
        bear_score += 2
        buckets_bear.add("trend")
        reasons.append("4H bearish trend")

    if bias_1h == "bullish":
        bull_score += 2
        buckets_bull.add("structure")
        reasons.append("1H bullish structure")
    elif bias_1h == "bearish":
        bear_score += 2
        buckets_bear.add("structure")
        reasons.append("1H bearish structure")

    # Momentum bucket
    if last_15m["rsi"] > 55:
        bull_score += 1
        buckets_bull.add("momentum")
        reasons.append("RSI bullish")
    elif last_15m["rsi"] < 45:
        bear_score += 1
        buckets_bear.add("momentum")
        reasons.append("RSI bearish")

    if last_15m["macd"] > last_15m["macd_signal"] and last_15m["macd_hist"] > 0:
        bull_score += 1
        buckets_bull.add("momentum")
        reasons.append("MACD bullish")
    elif last_15m["macd"] < last_15m["macd_signal"] and last_15m["macd_hist"] < 0:
        bear_score += 1
        buckets_bear.add("momentum")
        reasons.append("MACD bearish")

    # Trigger bucket
    if breakout_15m == "bullish":
        bull_score += 1
        buckets_bull.add("trigger")
        reasons.append("15M breakout up")
    elif breakout_15m == "bearish":
        bear_score += 1
        buckets_bear.add("trigger")
        reasons.append("15M breakout down")

    if patterns["direction"] == "bullish":
        bull_score += 1
        buckets_bull.add("price_action")
        reasons.append(f"5M pattern {patterns['labels']}")
    elif patterns["direction"] == "bearish":
        bear_score += 1
        buckets_bear.add("price_action")
        reasons.append(f"5M pattern {patterns['labels']}")

    # Confluence bucket
    if sr == "support":
        bull_score += 1
        buckets_bull.add("confluence")
        reasons.append("Near support zone")
    elif sr == "resistance":
        bear_score += 1
        buckets_bear.add("confluence")
        reasons.append("Near resistance zone")

    if ob == "bullish":
        bull_score += 1
        buckets_bull.add("confluence")
        reasons.append("Bullish order block")
    elif ob == "bearish":
        bear_score += 1
        buckets_bear.add("confluence")
        reasons.append("Bearish order block")

    if volume_spike(df_5m):
        if bull_score > bear_score:
            bull_score += 1
            buckets_bull.add("volume")
            reasons.append("Volume spike confirms move")
        elif bear_score > bull_score:
            bear_score += 1
            buckets_bear.add("volume")
            reasons.append("Volume spike confirms move")

    if cooldown_filter(df_5m):
        rejected.append("cooldown_after_strong_candle")

    if breakout_15m != "none" and not consolidation_before_breakout(df_15m):
        rejected.append("breakout_without_consolidation")

    if news_risk_active(ts):
        rejected.append("high_impact_news_window")

    if guard.trading_paused():
        rejected.append("risk_guard_pause_active")

    side = "WAIT"
    score = max(bull_score, bear_score)

    # Require confluence across multiple categories
    if bull_score >= 6 and bull_score > bear_score and len(buckets_bull) >= MIN_CONFIRMATION_BUCKETS:
        side = "BUY"
    elif bear_score >= 6 and bear_score > bull_score and len(buckets_bear) >= MIN_CONFIRMATION_BUCKETS:
        side = "SELL"

    if rejected:
        side = "WAIT"

    context = {
        "timestamp": ts,
        "regime": regime,
        "volatility_state": vol_state,
        "bull_score": bull_score,
        "bear_score": bear_score,
    }

    if side == "WAIT":
        signal = Signal(
            action="WAIT",
            confidence=confidence_label(score),
            score=score,
            entry=None,
            stop_loss=None,
            tp1=None,
            tp2=None,
            risk_pct=0.0,
            position_size=0.0,
            trailing_distance=None,
            reason=" | ".join(reasons) if reasons else "No valid multi-factor alignment",
            rejected_reason=" | ".join(rejected),
        )
        return signal, context

    entry = round(float(last_5m["close"]), 2)
    sl, tp1, tp2, risk_pct, pos_size, trailing_dist = build_trade_levels(
        side=side,
        entry=entry,
        current_atr=float(last_5m["atr"]),
        score=score,
        regime=regime,
        vol_state=vol_state,
        equity=guard.equity,
    )

    signal = Signal(
        action=side,
        confidence=confidence_label(score),
        score=score,
        entry=entry,
        stop_loss=sl,
        tp1=tp1,
        tp2=tp2,
        risk_pct=risk_pct,
        position_size=pos_size,
        trailing_distance=trailing_dist,
        reason=" | ".join(reasons),
        rejected_reason="",
    )
    return signal, context


# ============================================================
# PAPER TRADE TRACKER
# ============================================================
class PaperTradeTracker:
    def __init__(self, guard: RiskGuard) -> None:
        self.guard = guard
        self.open_trade = None

    def maybe_open(self, signal: Signal, ts: pd.Timestamp) -> None:
        if signal.action not in {"BUY", "SELL"} or self.open_trade is not None:
            return

        self.open_trade = {
            "side": signal.action,
            "entry_time": ts,
            "entry": signal.entry,
            "sl": signal.stop_loss,
            "tp1": signal.tp1,
            "tp2": signal.tp2,
            "trailing": signal.trailing_distance,
            "size": signal.position_size,
            "risk_distance": abs(signal.entry - signal.stop_loss),
            "tp1_hit": False,
        }

    def update(self, df_5m: pd.DataFrame) -> Optional[TradeResult]:
        if self.open_trade is None:
            return None

        t = self.open_trade
        side = t["side"]
        sign = map_side_to_sign(side)

        candles = df_5m[df_5m["timestamp"] >= t["entry_time"]]
        if len(candles) < 2:
            return None

        entry = t["entry"]
        sl = t["sl"]
        tp1 = t["tp1"]
        tp2 = t["tp2"]
        trailing = t["trailing"]

        exit_price = None
        exit_time = None
        exit_reason = ""
        max_favorable = entry

        for _, row in candles.iloc[1:].iterrows():
            high = row["high"]
            low = row["low"]

            if side == "BUY":
                max_favorable = max(max_favorable, high)
                if not t["tp1_hit"] and high >= tp1:
                    t["tp1_hit"] = True
                    sl = max(sl, entry)
                if t["tp1_hit"] and trailing and trailing > 0:
                    sl = max(sl, max_favorable - trailing)

                if low <= sl:
                    exit_price = sl
                    exit_time = row["timestamp"]
                    exit_reason = "stop_or_trailing"
                    break
                if high >= tp2:
                    exit_price = tp2
                    exit_time = row["timestamp"]
                    exit_reason = "tp2_hit"
                    break
            else:
                max_favorable = min(max_favorable, low)
                if not t["tp1_hit"] and low <= tp1:
                    t["tp1_hit"] = True
                    sl = min(sl, entry)
                if t["tp1_hit"] and trailing and trailing > 0:
                    sl = min(sl, max_favorable + trailing)

                if high >= sl:
                    exit_price = sl
                    exit_time = row["timestamp"]
                    exit_reason = "stop_or_trailing"
                    break
                if low <= tp2:
                    exit_price = tp2
                    exit_time = row["timestamp"]
                    exit_reason = "tp2_hit"
                    break

        if exit_price is None:
            return None

        gross = (exit_price - entry) * sign * t["size"]
        fees = (entry + exit_price) * t["size"] * FEE_RATE
        slippage = (entry + exit_price) * t["size"] * SLIPPAGE_RATE
        pnl = gross - fees - slippage
        risk_amt = max(t["risk_distance"] * t["size"], 1e-9)

        result = TradeResult(
            side=side,
            entry_time=t["entry_time"],
            exit_time=exit_time,
            entry_price=entry,
            exit_price=round(exit_price, 2),
            stop_loss=t["sl"],
            tp1=t["tp1"],
            tp2=t["tp2"],
            bars_held=len(candles) - 1,
            pnl=round(pnl, 4),
            pnl_pct=round(safe_div(pnl, self.guard.equity), 6),
            r_multiple=round(safe_div(pnl, risk_amt), 4),
            result="WIN" if pnl > 0 else "LOSS",
            reason=exit_reason,
        )

        self.guard.update_after_trade(result.pnl)
        self.open_trade = None
        return result


# ============================================================
# BACKTEST
# ============================================================
def slice_until(df: pd.DataFrame, ts: pd.Timestamp, min_rows: int = 80) -> Optional[pd.DataFrame]:
    out = df[df["timestamp"] <= ts]
    if len(out) < min_rows:
        return None
    return out


def compute_backtest_metrics(trades: List[TradeResult], start_equity: float) -> Dict[str, float]:
    if not trades:
        return {
            "trades": 0,
            "win_rate": 0.0,
            "payoff_ratio": 0.0,
            "avg_duration_bars": 0.0,
            "sharpe_like": 0.0,
            "net_pnl": 0.0,
            "max_drawdown_pct": 0.0,
        }

    pnls = [t.pnl for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    rets = [t.pnl_pct for t in trades]

    equity = start_equity
    peak = start_equity
    max_dd = 0.0
    for p in pnls:
        equity += p
        peak = max(peak, equity)
        dd = safe_div((peak - equity), peak)
        max_dd = max(max_dd, dd)

    avg_ret = statistics.mean(rets) if rets else 0.0
    std_ret = statistics.pstdev(rets) if len(rets) > 1 else 0.0
    sharpe_like = safe_div(avg_ret, std_ret) * math.sqrt(len(rets)) if std_ret > 0 else 0.0

    return {
        "trades": len(trades),
        "win_rate": round(len(wins) / len(trades), 4),
        "payoff_ratio": round(safe_div(statistics.mean(wins) if wins else 0.0, abs(statistics.mean(losses)) if losses else 1.0), 4),
        "avg_duration_bars": round(statistics.mean([t.bars_held for t in trades]), 2),
        "sharpe_like": round(sharpe_like, 4),
        "net_pnl": round(sum(pnls), 4),
        "max_drawdown_pct": round(max_dd, 4),
    }


def run_backtest(symbol: str, limit: int = BACKTEST_LIMIT) -> None:
    print(f"Running backtest for {symbol} with {limit} candles...")

    df_5m = fetch_ohlcv(symbol, BACKTEST_TIMEFRAME, limit=limit)
    data_all = {
        "5m": df_5m,
        "15m": resample_ohlcv(df_5m, "15min"),
        "1h": resample_ohlcv(df_5m, "1h"),
        "4h": resample_ohlcv(df_5m, "4h"),
    }

    guard = RiskGuard()
    tracker = PaperTradeTracker(guard)
    trades: List[TradeResult] = []

    for i in range(180, len(df_5m)):
        ts = df_5m.iloc[i]["timestamp"]

        sliced = {}
        valid = True
        for tf, d in data_all.items():
            part = slice_until(d, ts, min_rows=80 if tf != "4h" else 40)
            if part is None:
                valid = False
                break
            sliced[tf] = part
        if not valid:
            continue

        guard.tick()
        signal, context = analyze_market(sliced, guard)
        log_signal(signal, context)

        # Backtest entry on next candle open with slippage
        if signal.action in {"BUY", "SELL"} and tracker.open_trade is None and i + 1 < len(df_5m):
            next_open = float(df_5m.iloc[i + 1]["open"])
            slip = next_open * SLIPPAGE_RATE
            entry = next_open + slip if signal.action == "BUY" else next_open - slip

            shifted_signal = Signal(
                action=signal.action,
                confidence=signal.confidence,
                score=signal.score,
                entry=round(entry, 2),
                stop_loss=signal.stop_loss,
                tp1=signal.tp1,
                tp2=signal.tp2,
                risk_pct=signal.risk_pct,
                position_size=signal.position_size,
                trailing_distance=signal.trailing_distance,
                reason=signal.reason,
                rejected_reason=signal.rejected_reason,
            )
            tracker.maybe_open(shifted_signal, df_5m.iloc[i + 1]["timestamp"])

        closed = tracker.update(df_5m.iloc[: i + 1])
        if closed:
            trades.append(closed)
            log_trade(closed, path=BACKTEST_LOG_PATH)

    metrics = compute_backtest_metrics(trades, ACCOUNT_EQUITY)
    print("Backtest metrics:")
    for k, v in metrics.items():
        print(f"  {k}: {v}")


# ============================================================
# OUTPUT
# ============================================================
def print_signal(signal: Signal, context: Dict[str, object]) -> None:
    print("\n" + "=" * 72)
    print(f"ACTION        : {signal.action}")
    print(f"CONFIDENCE    : {signal.confidence} (score {signal.score})")
    print(f"ENTRY         : {signal.entry}")
    print(f"STOP LOSS     : {signal.stop_loss}")
    print(f"TP1 / TP2     : {signal.tp1} / {signal.tp2}")
    print(f"RISK %        : {round(signal.risk_pct * 100, 2)}")
    print(f"POSITION SIZE : {round(signal.position_size, 6)}")
    print(f"TRAIL DIST    : {signal.trailing_distance}")
    print(f"REGIME        : {context.get('regime')} | VOL: {context.get('volatility_state')}")
    print(f"BULL/BEAR     : {context.get('bull_score')} / {context.get('bear_score')}")
    print(f"REASON        : {signal.reason}")
    if signal.rejected_reason:
        print(f"FILTERED      : {signal.rejected_reason}")
    print("=" * 72)


# ============================================================
# EXECUTION PLACEHOLDER
# ============================================================
def execute_trade(signal: Signal) -> None:
    if PAPER_MODE:
        print("Paper mode ON: no live orders sent")
        return
    raise NotImplementedError("Live execution is intentionally disabled")


# ============================================================
# TESTS
# ============================================================
def build_mock_ohlcv(rows: int = 220, trend: str = "up") -> pd.DataFrame:
    ts = pd.date_range("2026-01-01", periods=rows, freq="5min", tz="UTC")
    price = 100.0
    rows_out = []

    for i in range(rows):
        if trend == "up":
            price += 0.2
        elif trend == "down":
            price -= 0.2
        else:
            price += 0.03 if i % 2 == 0 else -0.03

        o = price - 0.08
        c = price + 0.08 if trend != "down" else price - 0.08
        h = max(o, c) + 0.16
        l = min(o, c) - 0.16
        v = 800 + (i % 15) * 5
        rows_out.append([ts[i], o, h, l, c, v])

    return add_indicators(pd.DataFrame(rows_out, columns=["timestamp", "open", "high", "low", "close", "volume"]))


def run_tests() -> None:
    up = build_mock_ohlcv(rows=1400, trend="up")
    down = build_mock_ohlcv(rows=1400, trend="down")
    flat = build_mock_ohlcv(rows=1400, trend="flat")

    assert trend_bias(up) == "bullish"
    assert trend_bias(down) == "bearish"
    assert confidence_label(7) == "High"
    assert confidence_label(5) == "Medium"
    assert confidence_label(2) == "Low"

    sl, tp1, tp2, risk_pct, size, trail = build_trade_levels("BUY", 100.0, 1.2, 7, "trend", "normal", 10000)
    assert sl < 100.0 < tp1 < tp2
    assert risk_pct > 0
    assert size > 0
    assert trail > 0

    assert detect_breakout(up) in {"bullish", "none"}
    assert detect_breakout(down) in {"bearish", "none"}
    assert market_regime(flat) in {"trend", "chop"}

    guard = RiskGuard()
    data = {
        "5m": up,
        "15m": resample_ohlcv(up, "15min"),
        "1h": resample_ohlcv(up, "1h"),
        "4h": resample_ohlcv(up, "4h"),
    }
    sig, ctx = analyze_market(data, guard)
    assert sig.action in {"BUY", "SELL", "WAIT"}
    assert "regime" in ctx

    print("All tests passed.")


# ============================================================
# MAIN LOOP
# ============================================================
def main() -> None:
    global exchange

    print(f"Starting bot for {SYMBOL} on {EXCHANGE_NAME}")
    print(f"Data source: {'ccxt' if ccxt is not None else 'binance-public-rest'}")
    print(f"Proxy: {PROXY or 'None'}")
    print(f"Telegram: {'enabled' if TELEGRAM_ENABLED else 'disabled'}")
    print(f"Backtest mode: {RUN_BACKTEST}")

    send_telegram(f"Bot started. Pair={SYMBOL} Paper={PAPER_MODE}")

    if RUN_BACKTEST:
        run_backtest(SYMBOL)
        return

    guard = RiskGuard()
    tracker = PaperTradeTracker(guard)
    last_action = None
    loops = 0

    while True:
        try:
            loops += 1
            if loops % RECONNECT_EVERY_LOOPS == 0:
                exchange = refresh_exchange_client()
                print("[Health] Exchange client refreshed")

            data = fetch_all_timeframes(SYMBOL, limit=DEFAULT_LIMIT)

            guard.tick()
            signal, context = analyze_market(data, guard)
            print_signal(signal, context)
            log_signal(signal, context)

            closed = tracker.update(data["5m"])
            if closed:
                log_trade(closed)
                print(f"[Paper Trade Closed] {closed.result} pnl={closed.pnl} r={closed.r_multiple}")
                send_telegram(f"Paper trade closed: {closed.result} pnl={closed.pnl} r={closed.r_multiple}")

            if signal.action in {"BUY", "SELL"}:
                tracker.maybe_open(signal, data["5m"].iloc[-1]["timestamp"])
                execute_trade(signal)

            if signal.action in {"BUY", "SELL"} or last_action != "WAIT":
                send_telegram(format_signal_message(signal, SYMBOL))

            last_action = signal.action

        except Exception as exc:
            msg = f"[Bot Error] {exc}"
            print(msg)
            send_telegram(msg)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    run_tests()
    main()
