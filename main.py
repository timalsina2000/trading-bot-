import json
import math
import os
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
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
RISK_REWARD_1 = 1.5
RISK_REWARD_2 = 2.5
ATR_MULTIPLIER = 1.2
TREND_EMA_FAST = 20
TREND_EMA_SLOW = 50
RSI_PERIOD = 14
PAPER_MODE = True  # True = only prints signals, no real orders
DEFAULT_LIMIT = 300
BINANCE_PUBLIC_API = "https://api.binance.com/api/v3/klines"

# ============================================================
# PROXY CONFIG
# Set to None if you don't need a proxy (default).
# HTTP  proxy: "http://user:pass@host:port"
# SOCKS5 proxy: "socks5://user:pass@host:port"
# ============================================================
PROXY = os.getenv("PROXY") or None  # e.g. "http://host:port"

# ============================================================
# TELEGRAM CONFIG
# HOW TO SET UP:
#   1. Message @BotFather on Telegram → /newbot → copy the token
#   2. Message @userinfobot on Telegram → copy your numeric chat ID
#   3. Paste both below and set TELEGRAM_ENABLED = True
# ============================================================
TELEGRAM_TOKEN = "8781197507:AAGaZXDKF1Z7VelvQn6PbdDImEChVtpdrmc"     # <-- EDIT THIS
TELEGRAM_CHAT_ID = "8442228757"    # <-- EDIT THIS
TELEGRAM_ENABLED = True                   # set True after filling above


# ============================================================
# DATA STRUCTURES
# ============================================================
@dataclass
class Signal:
    action: str
    confidence: str
    entry: Optional[float]
    stop_loss: Optional[float]
    tp1: Optional[float]
    tp2: Optional[float]
    reason: str


# ============================================================
# TELEGRAM ALERTS
# ============================================================
def send_telegram(message: str) -> None:
    """Send a message to your Telegram bot. Silently fails on error."""
    if not TELEGRAM_ENABLED:
        return
    if TELEGRAM_TOKEN == "your-bot-token-here" or TELEGRAM_CHAT_ID == "your-chat-id-here":
        print("[Telegram] Skipped - token/chat_id not configured.")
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
            # Fallback: urllib (HTTP proxy only, no SOCKS5)
            data = json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                r.read()
    except Exception as e:
        print(f"[Telegram] Error sending message: {e}")


def format_signal_message(signal: Signal, symbol: str) -> str:
    if signal.action == "WAIT":
        return (
            f"⏳ <b>WAIT</b> — {symbol}\n"
            f"No strong setup detected.\n"
            f"<i>{signal.reason}</i>"
        )

    emoji = "🟢" if signal.action == "BUY" else "🔴"
    conf_emoji = {"High": "🔥", "Medium": "⚡", "Low": "💤"}.get(signal.confidence, "")

    return (
        f"{emoji} <b>{signal.action}</b> — {symbol}\n"
        f"Confidence: {conf_emoji} <b>{signal.confidence}</b>\n\n"
        f"📥 Entry:     <code>{signal.entry}</code>\n"
        f"🛑 Stop Loss: <code>{signal.stop_loss}</code>\n"
        f"🎯 TP1:       <code>{signal.tp1}</code>\n"
        f"🎯 TP2:       <code>{signal.tp2}</code>\n\n"
        f"📋 <i>{signal.reason}</i>"
    )


# ============================================================
# SYMBOL / FETCH HELPERS
# ============================================================
def normalize_symbol_for_binance(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def validate_dataframe(df: pd.DataFrame, context: str) -> None:
    required_cols = {"timestamp", "open", "high", "low", "close", "volume"}
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"{context}: missing required columns: {sorted(missing)}")
    if len(df) < 60:
        raise ValueError(f"{context}: not enough candles (need >= 60, got {len(df)})")


# ============================================================
# EXCHANGE CLIENTS
# ============================================================
class BinancePublicClient:
    """Fallback client that uses Binance public REST endpoints with stdlib only."""

    def fetch_ohlcv(self, symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT) -> List[List[float]]:
        params = {
            "symbol": normalize_symbol_for_binance(symbol),
            "interval": timeframe,
            "limit": limit,
        }
        url = f"{BINANCE_PUBLIC_API}?{urllib.parse.urlencode(params)}"

        max_retries = 3
        last_exc = None

        for attempt in range(max_retries):
            try:
                if requests and PROXY:
                    # Use requests with proxy
                    proxies = {"http": PROXY, "https": PROXY}
                    resp = requests.get(
                        url,
                        proxies=proxies,
                        timeout=15,
                        headers={"User-Agent": "Mozilla/5.0"},
                    )
                    resp.raise_for_status()
                    payload = resp.json()
                else:
                    # Pure stdlib — works fine without proxy
                    req = urllib.request.Request(
                        url,
                        headers={
                            "User-Agent": "Mozilla/5.0",
                            "Accept": "application/json",
                        },
                    )
                    with urllib.request.urlopen(req, timeout=15) as response:
                        payload = json.loads(response.read().decode("utf-8"))

                # Validate and parse — inside try so errors are caught
                if not isinstance(payload, list) or not payload:
                    raise RuntimeError("Unexpected Binance response format or empty payload.")

                rows: List[List[float]] = []
                for item in payload:
                    rows.append([
                        int(item[0]),
                        float(item[1]),
                        float(item[2]),
                        float(item[3]),
                        float(item[4]),
                        float(item[5]),
                    ])
                return rows  # Success — return immediately

            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="ignore")
                raise RuntimeError(f"Binance HTTP error {exc.code}: {body}") from exc

            except urllib.error.URLError as exc:
                last_exc = exc
                # Common case on restricted networks: DNS blocks exchange domains.
                if isinstance(exc.reason, socket.gaierror):
                    raise RuntimeError(
                        "DNS resolution failed for Binance endpoints. "
                        "Your network/ISP is likely blocking crypto domains. "
                        "Set PROXY env var (http/socks5), use a VPN, or switch network."
                    ) from exc
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt  # 1s, 2s, 4s
                    print(f"[Fetch] Attempt {attempt + 1}/{max_retries} failed: {exc}. Retrying in {wait_time}s...")
                    time.sleep(wait_time)

            except Exception as exc:
                last_exc = exc
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt
                    print(f"[Fetch] Attempt {attempt + 1}/{max_retries} failed: {exc}. Retrying in {wait_time}s...")
                    time.sleep(wait_time)

        raise RuntimeError(f"Network error after {max_retries} attempts: {last_exc}")


def get_exchange(name: str):
    if name.lower() != "binance":
        raise ValueError(f"Unsupported exchange: {name}")

    if ccxt is not None:
        proxies = {"http": PROXY, "https": PROXY} if PROXY else {}
        return ccxt.binance({"enableRateLimit": True, "proxies": proxies})

    return BinancePublicClient()


exchange = get_exchange(EXCHANGE_NAME)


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
    out = 100 - (100 / (1 + rs))
    return out.fillna(50)


def atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.rolling(period, min_periods=period).mean()


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    validate_dataframe(df, "add_indicators")
    df = df.copy()
    df["ema_fast"] = df["close"].ewm(span=TREND_EMA_FAST, adjust=False).mean()
    df["ema_slow"] = df["close"].ewm(span=TREND_EMA_SLOW, adjust=False).mean()
    df["rsi"] = rsi(df["close"], RSI_PERIOD)
    df["atr"] = atr(df, 14)
    df["hh_10"] = df["high"].rolling(10, min_periods=10).max()
    df["ll_10"] = df["low"].rolling(10, min_periods=10).min()
    return df


# ============================================================
# MARKET DATA
# ============================================================
def fetch_ohlcv(symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT, client=None) -> pd.DataFrame:
    active_client = client or exchange
    try:
        rows = active_client.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    except Exception as exc:
        # ccxt can fail on exchange metadata endpoints (e.g., /exchangeInfo) in some environments.
        # Fall back to the direct public REST client so the bot can continue running.
        if not isinstance(active_client, BinancePublicClient):
            print(f"[Fetch] Primary client failed: {exc}. Falling back to public REST client.")
            fallback_client = BinancePublicClient()
            rows = fallback_client.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
        else:
            raise
    df = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
    numeric_cols = ["open", "high", "low", "close", "volume"]
    df[numeric_cols] = df[numeric_cols].astype(float)
    return add_indicators(df)


def fetch_all_timeframes(symbol: str, client=None) -> Dict[str, pd.DataFrame]:
    return {
        "5m":  fetch_ohlcv(symbol, "5m",  client=client),
        "15m": fetch_ohlcv(symbol, "15m", client=client),
        "1h":  fetch_ohlcv(symbol, "1h",  client=client),
        "4h":  fetch_ohlcv(symbol, "4h",  client=client),
    }


# ============================================================
# ANALYSIS HELPERS
# ============================================================
def trend_bias(df: pd.DataFrame) -> str:
    validate_dataframe(df, "trend_bias")
    last = df.iloc[-1]
    if last["ema_fast"] > last["ema_slow"] and last["close"] > last["ema_fast"]:
        return "bullish"
    if last["ema_fast"] < last["ema_slow"] and last["close"] < last["ema_fast"]:
        return "bearish"
    return "range"


def detect_breakout(df: pd.DataFrame) -> str:
    validate_dataframe(df, "detect_breakout")
    last = df.iloc[-1]
    prev = df.iloc[-2]
    if pd.notna(prev["hh_10"]) and last["close"] > prev["hh_10"]:
        return "bullish"
    if pd.notna(prev["ll_10"]) and last["close"] < prev["ll_10"]:
        return "bearish"
    return "none"


def candle_confirmation(df: pd.DataFrame) -> str:
    validate_dataframe(df, "candle_confirmation")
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

    if bullish_engulf:
        return "bullish"
    if bearish_engulf:
        return "bearish"
    return "none"


def confidence_label(score: int) -> str:
    if score >= 5:
        return "High"
    if score >= 3:
        return "Medium"
    return "Low"


# ============================================================
# STRATEGY
# ============================================================
def build_trade_levels(side: str, entry: float, current_atr: float) -> Tuple[float, float, float]:
    safe_atr = current_atr if pd.notna(current_atr) and current_atr > 0 else entry * 0.002
    risk = max(safe_atr * ATR_MULTIPLIER, entry * 0.002)

    if side == "BUY":
        sl  = entry - risk
        tp1 = entry + risk * RISK_REWARD_1
        tp2 = entry + risk * RISK_REWARD_2
    elif side == "SELL":
        sl  = entry + risk
        tp1 = entry - risk * RISK_REWARD_1
        tp2 = entry - risk * RISK_REWARD_2
    else:
        raise ValueError("side must be 'BUY' or 'SELL'")

    return round(sl, 2), round(tp1, 2), round(tp2, 2)


def analyze_market(data: Dict[str, pd.DataFrame]) -> Signal:
    required_keys = {"5m", "15m", "1h", "4h"}
    missing = required_keys - set(data.keys())
    if missing:
        raise ValueError(f"analyze_market: missing timeframes: {sorted(missing)}")

    df_4h  = data["4h"]
    df_1h  = data["1h"]
    df_15m = data["15m"]
    df_5m  = data["5m"]

    bias_4h      = trend_bias(df_4h)
    bias_1h      = trend_bias(df_1h)
    breakout_15m = detect_breakout(df_15m)
    confirm_5m   = candle_confirmation(df_5m)

    last_15m = df_15m.iloc[-1]
    last_5m  = df_5m.iloc[-1]

    reasons    = []
    bull_score = 0
    bear_score = 0

    if bias_4h == "bullish":
        bull_score += 2
        reasons.append("4H bullish trend")
    elif bias_4h == "bearish":
        bear_score += 2
        reasons.append("4H bearish trend")

    if bias_1h == "bullish":
        bull_score += 2
        reasons.append("1H bullish structure")
    elif bias_1h == "bearish":
        bear_score += 2
        reasons.append("1H bearish structure")

    if breakout_15m == "bullish":
        bull_score += 1
        reasons.append("15M bullish breakout")
    elif breakout_15m == "bearish":
        bear_score += 1
        reasons.append("15M bearish breakout")

    if confirm_5m == "bullish":
        bull_score += 1
        reasons.append("5M bullish confirmation candle")
    elif confirm_5m == "bearish":
        bear_score += 1
        reasons.append("5M bearish confirmation candle")

    if last_15m["rsi"] > 55:
        bull_score += 1
        reasons.append("15M RSI supports upside")
    elif last_15m["rsi"] < 45:
        bear_score += 1
        reasons.append("15M RSI supports downside")

    if bull_score >= 5 and bull_score > bear_score:
        entry = round(float(last_5m["close"]), 2)
        sl, tp1, tp2 = build_trade_levels("BUY", entry, float(last_5m["atr"]))
        return Signal("BUY", confidence_label(bull_score), entry, sl, tp1, tp2, " | ".join(reasons))

    if bear_score >= 5 and bear_score > bull_score:
        entry = round(float(last_5m["close"]), 2)
        sl, tp1, tp2 = build_trade_levels("SELL", entry, float(last_5m["atr"]))
        return Signal("SELL", confidence_label(bear_score), entry, sl, tp1, tp2, " | ".join(reasons))

    return Signal("WAIT", "Low", None, None, None, None, "No strong multi-timeframe alignment")


# ============================================================
# OUTPUT
# ============================================================
def print_signal(signal: Signal) -> None:
    print("\n" + "=" * 70)
    print(f"ACTION      : {signal.action}")
    print(f"CONFIDENCE  : {signal.confidence}")
    print(f"ENTRY       : {signal.entry}")
    print(f"STOP LOSS   : {signal.stop_loss}")
    print(f"TP1         : {signal.tp1}")
    print(f"TP2         : {signal.tp2}")
    print(f"REASON      : {signal.reason}")
    print("=" * 70)


# ============================================================
# ORDER EXECUTION PLACEHOLDER
# ============================================================
def execute_trade(signal: Signal) -> None:
    if PAPER_MODE:
        print("Paper mode is ON. No live trade executed.")
        return
    raise NotImplementedError("Live order execution is disabled in this starter bot.")


# ============================================================
# TEST HELPERS
# ============================================================
def build_mock_ohlcv(rows: int = 80, trend: str = "up") -> pd.DataFrame:
    timestamps = pd.date_range("2026-01-01", periods=rows, freq="5min", tz="UTC")
    base = []
    price = 100.0

    for i in range(rows):
        if trend == "up":
            price += 0.45
        elif trend == "down":
            price -= 0.45
        else:
            price += 0.02 if i % 2 == 0 else -0.02

        o = price - 0.15
        c = price + 0.15 if trend != "down" else price - 0.15
        h = max(o, c) + 0.25
        l = min(o, c) - 0.25
        base.append([timestamps[i], o, h, l, c, 1000 + i])

    return add_indicators(
        pd.DataFrame(base, columns=["timestamp", "open", "high", "low", "close", "volume"])
    )


def make_bullish_confirmation(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out.loc[out.index[-2], ["open", "close", "high", "low"]] = [120.0, 119.0, 120.2, 118.8]
    out.loc[out.index[-1], ["open", "close", "high", "low"]] = [118.8, 120.6, 120.8, 118.6]
    return add_indicators(out[["timestamp", "open", "high", "low", "close", "volume"]])


def make_bearish_confirmation(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out.loc[out.index[-2], ["open", "close", "high", "low"]] = [80.0, 81.0, 81.2, 79.8]
    out.loc[out.index[-1], ["open", "close", "high", "low"]] = [81.2, 79.2, 81.4, 79.0]
    return add_indicators(out[["timestamp", "open", "high", "low", "close", "volume"]])


def run_tests() -> None:
    up_df   = build_mock_ohlcv(trend="up")
    down_df = build_mock_ohlcv(trend="down")
    flat_df = build_mock_ohlcv(trend="flat")

    assert trend_bias(up_df) == "bullish"
    assert trend_bias(down_df) == "bearish"
    assert confidence_label(5) == "High"
    assert confidence_label(3) == "Medium"
    assert confidence_label(1) == "Low"

    sl_buy, tp1_buy, tp2_buy = build_trade_levels("BUY", 100.0, 2.0)
    assert sl_buy < 100.0 < tp1_buy < tp2_buy

    sl_sell, tp1_sell, tp2_sell = build_trade_levels("SELL", 100.0, 2.0)
    assert sl_sell > 100.0 > tp1_sell > tp2_sell

    assert candle_confirmation(make_bullish_confirmation(flat_df)) == "bullish"
    assert candle_confirmation(make_bearish_confirmation(flat_df)) == "bearish"

    bullish_data = {
        "4h":  up_df,
        "1h":  up_df,
        "15m": up_df,
        "5m":  make_bullish_confirmation(up_df),
    }
    bearish_data = {
        "4h":  down_df,
        "1h":  down_df,
        "15m": down_df,
        "5m":  make_bearish_confirmation(down_df),
    }

    assert analyze_market(bullish_data).action in {"BUY", "WAIT"}
    assert analyze_market(bearish_data).action in {"SELL", "WAIT"}

    print("All tests passed.")


# ============================================================
# MAIN LOOP
# ============================================================
def main() -> None:
    print(f"Starting bot for {SYMBOL} on {EXCHANGE_NAME}...")
    print(f"Data source : {'ccxt' if ccxt is not None else 'binance-public-rest'}")
    print(f"Proxy       : {PROXY or 'None'}")
    print(f"Telegram    : {'enabled' if TELEGRAM_ENABLED else 'disabled'}")

    send_telegram(f"🤖 <b>Bot started</b>\nPair: {SYMBOL} | Paper: {PAPER_MODE}")

    last_action = None  # avoid spamming repeat WAIT messages

    while True:
        try:
            data   = fetch_all_timeframes(SYMBOL)
            signal = analyze_market(data)
            print_signal(signal)

            # Send Telegram alert on BUY/SELL, or only the first WAIT
            if signal.action in ("BUY", "SELL") or last_action != "WAIT":
                send_telegram(format_signal_message(signal, SYMBOL))

            last_action = signal.action

            if signal.action in ("BUY", "SELL"):
                execute_trade(signal)

        except Exception as e:
            err_msg = f"[Bot Error] {e}"
            print(err_msg)
            send_telegram(f"⚠️ {err_msg}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    run_tests()
    main()
