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
EXCHANGE_NAME = os.getenv("EXCHANGE_NAME", "delta").lower()
FALLBACK_EXCHANGES = os.getenv("FALLBACK_EXCHANGES", "delta,kucoin,bybit,binance")
POLL_SECONDS = 60
DEFAULT_LIMIT = 1200

# Strategy
TREND_EMA_FAST = 20
TREND_EMA_SLOW = 50
RSI_PERIOD = 14
ATR_PERIOD = 14
ADX_PERIOD = 14
ADX_MIN_TREND = 18.0
RISK_REWARD_1 = 1.8
RISK_REWARD_2 = 3.2
BASE_ATR_MULTIPLIER = 1.2
CONSOLIDATION_BARS = 8
CONSOLIDATION_ATR_FACTOR = 0.75
STRONG_CANDLE_BODY_RATIO = 0.65
STRONG_CANDLE_ATR_FACTOR = 1.8
STRONG_CANDLE_COOLDOWN_BARS = 3
VOLUME_SPIKE_MULTIPLIER = 1.5
ORDER_BLOCK_LOOKBACK = 30
MIN_CONFIRMATION_BUCKETS = 3

# Risk controls
ACCOUNT_EQUITY = 10_000.0
BASE_RISK_PER_TRADE = 0.01
MAX_RISK_PER_TRADE = 0.025
MAX_CONSECUTIVE_LOSSES = 6
MAX_DRAWDOWN_PCT = 0.12
PAUSE_BARS_AFTER_PROTECTION = 12
TRAILING_ATR_MULTIPLIER = 1.0

# Execution realism / backtest
MAKER_FEE_RATE = 0.0002
TAKER_FEE_RATE = 0.0005
BASE_SLIPPAGE_RATE = 0.00012
MAX_SLIPPAGE_RATE = 0.0012
VOLATILITY_SLIPPAGE_MULTIPLIER = 0.25
LIQUIDITY_IMPACT_COEFFICIENT = 0.75
BACKTEST_LIMIT = 2500
RUN_BACKTEST = os.getenv("RUN_BACKTEST", "0") == "1"
BACKTEST_TIMEFRAME = os.getenv("BACKTEST_TIMEFRAME", "5m")

# Runtime
PAPER_MODE = True
USE_CCXT = os.getenv("USE_CCXT", "0") == "1"
BINANCE_PUBLIC_API = "https://api.binance.com/api/v3/klines"
BYBIT_PUBLIC_API = "https://api.bybit.com/v5/market/kline"
KUCOIN_PUBLIC_API = "https://api.kucoin.com/api/v1/market/candles"
DELTA_GLOBAL_PUBLIC_API = "https://api.delta.exchange/v2/history/candles"
DELTA_INDIA_PUBLIC_API = "https://api.india.delta.exchange/v2/history/candles"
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
def normalize_symbol_for_public_api(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def normalize_symbol_for_kucoin(symbol: str) -> str:
    return symbol.replace("/", "-").upper()


def normalize_symbol_for_delta(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def timeframe_to_bybit_interval(timeframe: str) -> str:
    mapping = {
        "1m": "1",
        "3m": "3",
        "5m": "5",
        "15m": "15",
        "30m": "30",
        "1h": "60",
        "2h": "120",
        "4h": "240",
        "6h": "360",
        "12h": "720",
        "1d": "D",
        "1w": "W",
        "1M": "M",
    }
    if timeframe not in mapping:
        raise ValueError(f"Unsupported timeframe for Bybit: {timeframe}")
    return mapping[timeframe]


def timeframe_to_kucoin_interval(timeframe: str) -> str:
    mapping = {
        "1m": "1min",
        "3m": "3min",
        "5m": "5min",
        "15m": "15min",
        "30m": "30min",
        "1h": "1hour",
        "2h": "2hour",
        "4h": "4hour",
        "6h": "6hour",
        "8h": "8hour",
        "12h": "12hour",
        "1d": "1day",
        "1w": "1week",
    }
    if timeframe not in mapping:
        raise ValueError(f"Unsupported timeframe for KuCoin: {timeframe}")
    return mapping[timeframe]


def timeframe_to_delta_resolution(timeframe: str) -> str:
    mapping = {
        "1m": "1m",
        "3m": "3m",
        "5m": "5m",
        "15m": "15m",
        "30m": "30m",
        "1h": "1h",
        "2h": "2h",
        "4h": "4h",
        "6h": "6h",
        "1d": "1d",
        "1w": "1w",
    }
    if timeframe not in mapping:
        raise ValueError(f"Unsupported timeframe for Delta: {timeframe}")
    return mapping[timeframe]


def timeframe_to_seconds(timeframe: str) -> int:
    mapping = {
        "1m": 60,
        "3m": 3 * 60,
        "5m": 5 * 60,
        "15m": 15 * 60,
        "30m": 30 * 60,
        "1h": 60 * 60,
        "2h": 2 * 60 * 60,
        "4h": 4 * 60 * 60,
        "6h": 6 * 60 * 60,
        "8h": 8 * 60 * 60,
        "12h": 12 * 60 * 60,
        "1d": 24 * 60 * 60,
        "1w": 7 * 24 * 60 * 60,
        "1M": 30 * 24 * 60 * 60,
    }
    if timeframe not in mapping:
        raise ValueError(f"Unsupported timeframe: {timeframe}")
    return mapping[timeframe]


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
            "symbol": normalize_symbol_for_public_api(symbol),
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


class BybitPublicClient:
    def fetch_ohlcv(self, symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT) -> List[List[float]]:
        params = {
            "category": "linear",
            "symbol": normalize_symbol_for_public_api(symbol),
            "interval": timeframe_to_bybit_interval(timeframe),
            "limit": limit,
        }
        url = f"{BYBIT_PUBLIC_API}?{urllib.parse.urlencode(params)}"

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

                if payload.get("retCode") != 0:
                    raise RuntimeError(f"Bybit API error {payload.get('retCode')}: {payload.get('retMsg')}")

                raw_rows = payload.get("result", {}).get("list", [])
                if not raw_rows:
                    raise RuntimeError("Unexpected Bybit response format")

                rows = []
                for item in raw_rows:
                    rows.append([
                        int(item[0]),
                        float(item[1]),
                        float(item[2]),
                        float(item[3]),
                        float(item[4]),
                        float(item[5]),
                    ])
                rows.sort(key=lambda x: x[0])
                return rows

            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="ignore")
                raise RuntimeError(f"Bybit HTTP error {exc.code}: {body}") from exc
            except urllib.error.URLError as exc:
                last_exc = exc
                if isinstance(exc.reason, socket.gaierror):
                    raise RuntimeError("DNS resolution failed for Bybit. Use PROXY/VPN or switch network.") from exc
                time.sleep(2 ** attempt)
            except Exception as exc:
                last_exc = exc
                time.sleep(2 ** attempt)

        raise RuntimeError(f"Network error after retries: {last_exc}")


class KucoinPublicClient:
    def fetch_ohlcv(self, symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT) -> List[List[float]]:
        params = {
            "symbol": normalize_symbol_for_kucoin(symbol),
            "type": timeframe_to_kucoin_interval(timeframe),
        }
        url = f"{KUCOIN_PUBLIC_API}?{urllib.parse.urlencode(params)}"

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

                if payload.get("code") != "200000":
                    raise RuntimeError(f"KuCoin API error {payload.get('code')}: {payload.get('msg')}")

                raw_rows = payload.get("data", [])
                if not raw_rows:
                    raise RuntimeError("Unexpected KuCoin response format")

                rows = []
                for item in raw_rows[:limit]:
                    rows.append([
                        int(item[0]) * 1000,
                        float(item[1]),
                        float(item[3]),
                        float(item[4]),
                        float(item[2]),
                        float(item[5]),
                    ])
                rows.sort(key=lambda x: x[0])
                return rows

            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="ignore")
                raise RuntimeError(f"KuCoin HTTP error {exc.code}: {body}") from exc
            except urllib.error.URLError as exc:
                last_exc = exc
                if isinstance(exc.reason, socket.gaierror):
                    raise RuntimeError("DNS resolution failed for KuCoin. Use PROXY/VPN or switch network.") from exc
                time.sleep(2 ** attempt)
            except Exception as exc:
                last_exc = exc
                time.sleep(2 ** attempt)

        raise RuntimeError(f"Network error after retries: {last_exc}")


class DeltaPublicClient:
    def fetch_ohlcv(self, symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT) -> List[List[float]]:
        tf_seconds = timeframe_to_seconds(timeframe)
        end_ts = int(time.time())
        start_ts = end_ts - (limit + 10) * tf_seconds
        params = {
            "resolution": timeframe_to_delta_resolution(timeframe),
            "symbol": normalize_symbol_for_delta(symbol),
            "start": start_ts,
            "end": end_ts,
        }

        urls = [
            f"{DELTA_INDIA_PUBLIC_API}?{urllib.parse.urlencode(params)}",
            f"{DELTA_GLOBAL_PUBLIC_API}?{urllib.parse.urlencode(params)}",
        ]

        last_exc = None
        for url in urls:
            for attempt in range(2):
                try:
                    if requests and PROXY:
                        proxies = {"http": PROXY, "https": PROXY}
                        resp = requests.get(url, proxies=proxies, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
                        resp.raise_for_status()
                        payload = resp.json()
                    else:
                        req = urllib.request.Request(
                            url,
                            headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
                        )
                        with urllib.request.urlopen(req, timeout=15) as response:
                            payload = json.loads(response.read().decode("utf-8"))

                    raw_rows = payload.get("result", payload.get("data", []))
                    if not isinstance(raw_rows, list) or not raw_rows:
                        raise RuntimeError("Unexpected Delta response format")

                    rows: List[List[float]] = []
                    for item in raw_rows[:limit]:
                        if isinstance(item, dict):
                            ts = item.get("time") or item.get("timestamp") or item.get("t")
                            o = item.get("open") or item.get("o")
                            h = item.get("high") or item.get("h")
                            l = item.get("low") or item.get("l")
                            c = item.get("close") or item.get("c")
                            v = item.get("volume") or item.get("v") or 0
                            if ts is None or o is None or h is None or l is None or c is None:
                                continue
                            ts_ms = int(float(ts) * 1000) if int(float(ts)) < 10**11 else int(float(ts))
                            rows.append([ts_ms, float(o), float(h), float(l), float(c), float(v)])
                        elif isinstance(item, list) and len(item) >= 6:
                            ts = int(float(item[0]))
                            ts_ms = ts * 1000 if ts < 10**11 else ts
                            rows.append([ts_ms, float(item[1]), float(item[2]), float(item[3]), float(item[4]), float(item[5])])

                    if not rows:
                        raise RuntimeError("Delta returned no parseable candles")
                    rows.sort(key=lambda x: x[0])
                    return rows[-limit:]

                except urllib.error.HTTPError as exc:
                    body = exc.read().decode("utf-8", errors="ignore")
                    last_exc = RuntimeError(f"Delta HTTP error {exc.code}: {body}")
                    time.sleep(2 ** attempt)
                except urllib.error.URLError as exc:
                    if isinstance(exc.reason, socket.gaierror):
                        last_exc = RuntimeError("DNS resolution failed for Delta. Use PROXY/VPN or switch network.")
                    else:
                        last_exc = exc
                    time.sleep(2 ** attempt)
                except Exception as exc:
                    last_exc = exc
                    time.sleep(2 ** attempt)

        raise RuntimeError(f"Network error after retries: {last_exc}")


def get_public_client(name: str):
    exchange_name = name.lower()
    if exchange_name == "binance":
        return BinancePublicClient()
    if exchange_name == "bybit":
        return BybitPublicClient()
    if exchange_name == "kucoin":
        return KucoinPublicClient()
    if exchange_name == "delta":
        return DeltaPublicClient()
    raise ValueError(f"Unsupported exchange for public REST fallback: {name}")


def get_exchange_fallback_order(primary: str) -> List[str]:
    supported = {"delta", "kucoin", "bybit", "binance"}
    parsed = [x.strip().lower() for x in FALLBACK_EXCHANGES.split(",") if x.strip()]
    ordered = [x for x in parsed if x in supported]
    if primary.lower() not in ordered:
        ordered.insert(0, primary.lower())

    # Keep order stable while removing duplicates
    deduped = []
    seen = set()
    for x in ordered:
        if x not in seen:
            deduped.append(x)
            seen.add(x)
    return deduped


def get_exchange(name: str):
    exchange_name = name.lower()
    if exchange_name not in {"binance", "bybit", "kucoin", "delta"}:
        raise ValueError(f"Unsupported exchange: {name}. Use 'delta', 'kucoin', 'bybit', or 'binance'.")
    if USE_CCXT and ccxt is not None:
        proxies = {"http": PROXY, "https": PROXY} if PROXY else {}
        exchange_class = getattr(ccxt, exchange_name, None)
        if exchange_class is not None:
            cfg = {"enableRateLimit": True, "proxies": proxies}
            if exchange_name == "bybit":
                cfg["options"] = {"defaultType": "linear"}
            return exchange_class(cfg)
    return get_public_client(exchange_name)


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


def dmi_adx(df: pd.DataFrame, period: int = 14) -> Tuple[pd.Series, pd.Series, pd.Series]:
    up_move = df["high"].diff()
    down_move = -df["low"].diff()
    plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
    minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)

    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    atr_smoothed = tr.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()

    plus_di = 100 * safe_div_series(plus_dm.ewm(alpha=1 / period, min_periods=period, adjust=False).mean(), atr_smoothed)
    minus_di = 100 * safe_div_series(minus_dm.ewm(alpha=1 / period, min_periods=period, adjust=False).mean(), atr_smoothed)
    dx = 100 * ((plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, math.nan))
    adx = dx.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    return plus_di.fillna(0), minus_di.fillna(0), adx.fillna(0)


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
    out["vol_std20"] = out["volume"].rolling(20, min_periods=20).std()
    out["range"] = out["high"] - out["low"]
    out["body"] = (out["close"] - out["open"]).abs()
    out["body_ratio"] = safe_div_series(out["body"], out["range"].replace(0, math.nan)).fillna(0)
    m, ms, mh = macd(out["close"])
    out["macd"] = m
    out["macd_signal"] = ms
    out["macd_hist"] = mh
    out["support_20"] = out["low"].rolling(20, min_periods=20).min()
    out["resistance_20"] = out["high"].rolling(20, min_periods=20).max()
    plus_di, minus_di, adx = dmi_adx(out, ADX_PERIOD)
    out["plus_di"] = plus_di
    out["minus_di"] = minus_di
    out["adx"] = adx
    out["swing_low_30"] = out["low"].rolling(30, min_periods=10).min()
    out["swing_high_30"] = out["high"].rolling(30, min_periods=10).max()
    out["swing_low_60"] = out["low"].rolling(60, min_periods=20).min()
    out["swing_high_60"] = out["high"].rolling(60, min_periods=20).max()
    return out


# ============================================================
# FETCH + RESAMPLE
# ============================================================
def fetch_ohlcv(symbol: str, timeframe: str, limit: int = DEFAULT_LIMIT, client=None) -> pd.DataFrame:
    active_client = client or exchange
    try:
        rows = active_client.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    except Exception as exc:
        print(f"[Fetch] Primary client failed: {exc}")
        rows = None
        last_exc = exc
        fallback_order = get_exchange_fallback_order(EXCHANGE_NAME)
        for ex_name in fallback_order:
            public_client = get_public_client(ex_name)
            if isinstance(active_client, type(public_client)):
                continue
            try:
                print(f"[Fetch] Trying fallback: {ex_name} public REST")
                rows = public_client.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
                break
            except Exception as fallback_exc:
                last_exc = fallback_exc
                print(f"[Fetch] Fallback {ex_name} failed: {fallback_exc}")

        if rows is None:
            raise RuntimeError(f"All exchange fallbacks failed. Last error: {last_exc}") from last_exc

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
    adx_val = float(last.get("adx", 0.0) or 0.0)
    if atr_val <= 0:
        return "range"
    ratio = ema_dist / atr_val
    if adx_val >= 25 and ratio >= 1.1:
        return "trend"
    if adx_val <= 16:
        return "chop"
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


def nearest_structural_levels(df: pd.DataFrame, lookback: int = 80) -> Tuple[Optional[float], Optional[float]]:
    validate_dataframe(df, "nearest_structural_levels")
    look = df.tail(lookback).copy()
    if len(look) < 10:
        return None, None

    current = float(look.iloc[-1]["close"])
    support_candidates = []
    resistance_candidates = []
    for window in (20, 30, 60):
        low_col = f"swing_low_{window}"
        high_col = f"swing_high_{window}"
        if low_col in look and pd.notna(look.iloc[-1][low_col]):
            support_candidates.append(float(look.iloc[-1][low_col]))
        if high_col in look and pd.notna(look.iloc[-1][high_col]):
            resistance_candidates.append(float(look.iloc[-1][high_col]))

    def nearest(values: List[float], prefer_below: bool) -> Optional[float]:
        if not values:
            return None
        filtered = [v for v in values if v <= current] if prefer_below else [v for v in values if v >= current]
        if not filtered:
            return None
        return min(filtered, key=lambda x: abs(current - x))

    return nearest(support_candidates, True), nearest(resistance_candidates, False)


def volume_confirmation(df: pd.DataFrame, direction: str) -> bool:
    validate_dataframe(df, "volume_confirmation")
    if direction not in {"bullish", "bearish"}:
        return False
    last = df.iloc[-1]
    vol_ma = float(last.get("vol_ma20", math.nan))
    vol_std = float(last.get("vol_std20", math.nan))
    if not math.isfinite(vol_ma) or vol_ma <= 0:
        return False

    vol_z = safe_div(float(last["volume"]) - vol_ma, vol_std if math.isfinite(vol_std) and vol_std > 0 else vol_ma)
    range_ok = float(last.get("range", 0.0) or 0.0) >= float(last.get("atr", 0.0) or 0.0) * 0.8
    close_up = float(last["close"]) > float(last["open"])
    dir_ok = close_up if direction == "bullish" else not close_up
    return vol_z >= 1.0 and range_ok and dir_ok


def near_sr_zone(df: pd.DataFrame) -> str:
    validate_dataframe(df, "near_sr_zone")
    last = df.iloc[-1]
    atr_val = last["atr"] if pd.notna(last["atr"]) and last["atr"] > 0 else last["close"] * 0.002
    support, resistance = nearest_structural_levels(df, lookback=80)

    if support is not None and abs(last["close"] - support) <= atr_val * 0.9:
        return "support"
    if resistance is not None and abs(last["close"] - resistance) <= atr_val * 0.9:
        return "resistance"
    return "none"


def order_block_signal(df: pd.DataFrame) -> str:
    validate_dataframe(df, "order_block_signal")
    look = df.tail(max(ORDER_BLOCK_LOOKBACK, 40)).copy()
    if len(look) < 20:
        return "none"

    atr_mean = look["atr"].dropna().tail(20).mean()
    if pd.isna(atr_mean) or atr_mean <= 0:
        return "none"

    latest = float(look.iloc[-1]["close"])
    for i in range(len(look) - 8, 3, -1):
        candle = look.iloc[i]
        next_3 = look.iloc[i + 1 : i + 4]
        if len(next_3) < 3:
            continue
        impulse = next_3["close"].iloc[-1] - candle["close"]
        impulse_strength = abs(impulse) / max(atr_mean, 1e-9)
        body_strength = safe_div(abs(candle["close"] - candle["open"]), max(candle["high"] - candle["low"], 1e-9))
        if impulse_strength < 1.2 or body_strength < 0.4:
            continue

        zone_low = float(min(candle["open"], candle["close"]))
        zone_high = float(max(candle["open"], candle["close"]))
        if candle["close"] < candle["open"] and impulse > 0:
            if zone_low * 0.995 <= latest <= zone_high * 1.01:
                return "bullish"
        if candle["close"] > candle["open"] and impulse < 0:
            if zone_low * 0.99 <= latest <= zone_high * 1.005:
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
    windows = sorted({CONSOLIDATION_BARS, 5, 8, 12})
    for window in windows:
        look = df_15m.tail(window + 1).iloc[:-1]
        if len(look) < window:
            continue
        atr_mean = look["atr"].dropna().mean()
        if pd.isna(atr_mean) or atr_mean <= 0:
            continue
        width = float(look["high"].max() - look["low"].min())
        compression = safe_div(width, atr_mean * window)
        if compression <= CONSOLIDATION_ATR_FACTOR:
            return True
    return False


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
        if drawdown >= MAX_DRAWDOWN_PCT and self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES:
            self.pause_bars_left = max(self.pause_bars_left, PAUSE_BARS_AFTER_PROTECTION)
        elif drawdown >= MAX_DRAWDOWN_PCT or self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES:
            self.pause_bars_left = max(self.pause_bars_left, max(6, PAUSE_BARS_AFTER_PROTECTION // 2))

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


def dynamic_risk_pct(score: int, vol_state: str, regime: str, adx_value: float) -> float:
    score_factor = min(max((score - 3) / 5.5, 0.4), 1.4)
    adx_factor = min(max(adx_value / 25.0, 0.7), 1.25)
    regime_factor = 1.08 if regime == "trend" else 0.85
    vol_factor = {"high": 0.72, "normal": 1.0, "low": 0.95}.get(vol_state, 1.0)
    risk_pct = BASE_RISK_PER_TRADE * score_factor * adx_factor * regime_factor * vol_factor
    return min(max(risk_pct, 0.0025), MAX_RISK_PER_TRADE)


def dynamic_atr_multiplier(regime: str, vol_state: str) -> float:
    regime_factor = 0.95 if regime == "trend" else 1.25
    vol_factor = {"high": 1.2, "normal": 1.0, "low": 0.9}.get(vol_state, 1.0)
    return BASE_ATR_MULTIPLIER * regime_factor * vol_factor


def structure_stop(df_5m: pd.DataFrame, side: str, entry: float, fallback_dist: float) -> float:
    look = df_5m.tail(50)
    if look.empty:
        return entry - fallback_dist if side == "BUY" else entry + fallback_dist
    if side == "BUY":
        swing = look["low"].rolling(6, min_periods=3).min().iloc[-1]
        if pd.notna(swing):
            return min(entry - fallback_dist * 0.8, float(swing) - fallback_dist * 0.25)
        return entry - fallback_dist
    swing = look["high"].rolling(6, min_periods=3).max().iloc[-1]
    if pd.notna(swing):
        return max(entry + fallback_dist * 0.8, float(swing) + fallback_dist * 0.25)
    return entry + fallback_dist


def dynamic_targets(side: str, entry: float, risk_distance: float, regime: str, adx_value: float) -> Tuple[float, float]:
    rr1 = RISK_REWARD_1
    rr2 = RISK_REWARD_2
    if regime == "trend":
        rr1 += 0.2
        rr2 += 0.8
    if adx_value >= 30:
        rr2 += 0.6

    if side == "BUY":
        return entry + risk_distance * rr1, entry + risk_distance * rr2
    return entry - risk_distance * rr1, entry - risk_distance * rr2


def estimate_slippage_rate(atr_pct: float, position_size: float, vol_ma20: float, regime: str) -> float:
    vol_component = min(max(atr_pct / 100.0, 0.0005), 0.02) * VOLATILITY_SLIPPAGE_MULTIPLIER
    liquidity_denom = max(vol_ma20, 1.0)
    size_ratio = min(position_size / liquidity_denom, 1.0)
    liquidity_component = size_ratio * LIQUIDITY_IMPACT_COEFFICIENT * 0.001
    regime_component = 0.00008 if regime == "chop" else 0.0
    slip = BASE_SLIPPAGE_RATE + vol_component + liquidity_component + regime_component
    return min(max(slip, BASE_SLIPPAGE_RATE), MAX_SLIPPAGE_RATE)


def estimate_transaction_cost(entry: float, exit_price: float, size: float, atr_pct: float, vol_ma20: float, regime: str) -> Tuple[float, float]:
    notional = (entry + exit_price) * size
    fee_rate = TAKER_FEE_RATE
    fees = notional * fee_rate
    slippage_rate = estimate_slippage_rate(atr_pct, size, vol_ma20, regime)
    slippage = notional * slippage_rate
    return fees, slippage


def build_trade_levels(
    side: str,
    df_5m: pd.DataFrame,
    entry: float,
    current_atr: float,
    score: int,
    regime: str,
    vol_state: str,
    adx_value: float,
    equity: float,
) -> Tuple[float, float, float, float, float, float]:
    safe_atr = current_atr if pd.notna(current_atr) and current_atr > 0 else entry * 0.002
    atr_mult = dynamic_atr_multiplier(regime, vol_state)
    atr_stop = max(safe_atr * atr_mult, entry * 0.0015)
    sl = structure_stop(df_5m, side, entry, atr_stop)
    risk_distance = max(abs(entry - sl), entry * 0.0012)

    if side in {"BUY", "SELL"}:
        tp1, tp2 = dynamic_targets(side, entry, risk_distance, regime, adx_value)
    else:
        raise ValueError("side must be BUY or SELL")

    risk_pct = dynamic_risk_pct(score, vol_state, regime, adx_value)
    risk_amount = equity * risk_pct
    position_size = safe_div(risk_amount, risk_distance)
    trailing_dist = max(safe_atr * TRAILING_ATR_MULTIPLIER, risk_distance * 0.6)

    return (
        round(sl, 2),
        round(tp1, 2),
        round(tp2, 2),
        risk_pct,
        max(position_size, 0.0),
        round(trailing_dist, 2),
    )


def score_weight_profile(regime: str, adx_value: float) -> Dict[str, float]:
    base = {
        "trend": 1.0,
        "structure": 1.0,
        "momentum": 1.0,
        "trigger": 1.0,
        "price_action": 0.8,
        "confluence": 1.0,
        "volume": 0.7,
    }
    if regime == "trend":
        base["trend"] = 1.3
        base["trigger"] = 1.2
        base["volume"] = 0.9
    else:
        base["confluence"] = 1.2
        base["price_action"] = 1.0
        base["trigger"] = 0.8

    if adx_value >= 28:
        base["trend"] += 0.2
        base["momentum"] += 0.15
    elif adx_value <= 16:
        base["trigger"] -= 0.2
        base["momentum"] -= 0.1
    return base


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
    adx_15m = float(last_15m.get("adx", 0.0) or 0.0)
    weights = score_weight_profile(regime, adx_15m)

    reasons: List[str] = []
    rejected: List[str] = []
    bull_score = 0.0
    bear_score = 0.0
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
        bull_score += 2.0 * weights["trend"]
        buckets_bull.add("trend")
        reasons.append("4H bullish trend")
    elif bias_4h == "bearish":
        bear_score += 2.0 * weights["trend"]
        buckets_bear.add("trend")
        reasons.append("4H bearish trend")

    if bias_1h == "bullish":
        bull_score += 2.0 * weights["structure"]
        buckets_bull.add("structure")
        reasons.append("1H bullish structure")
    elif bias_1h == "bearish":
        bear_score += 2.0 * weights["structure"]
        buckets_bear.add("structure")
        reasons.append("1H bearish structure")

    # Momentum bucket
    if last_15m["rsi"] > 55:
        bull_score += 1.0 * weights["momentum"]
        buckets_bull.add("momentum")
        reasons.append("RSI bullish")
    elif last_15m["rsi"] < 45:
        bear_score += 1.0 * weights["momentum"]
        buckets_bear.add("momentum")
        reasons.append("RSI bearish")

    if last_15m["macd"] > last_15m["macd_signal"] and last_15m["macd_hist"] > 0:
        bull_score += 1.0 * weights["momentum"]
        buckets_bull.add("momentum")
        reasons.append("MACD bullish")
    elif last_15m["macd"] < last_15m["macd_signal"] and last_15m["macd_hist"] < 0:
        bear_score += 1.0 * weights["momentum"]
        buckets_bear.add("momentum")
        reasons.append("MACD bearish")

    # Trigger bucket
    if breakout_15m == "bullish":
        bull_score += 1.0 * weights["trigger"]
        buckets_bull.add("trigger")
        reasons.append("15M breakout up")
    elif breakout_15m == "bearish":
        bear_score += 1.0 * weights["trigger"]
        buckets_bear.add("trigger")
        reasons.append("15M breakout down")

    if patterns["direction"] == "bullish":
        bull_score += 1.0 * weights["price_action"]
        buckets_bull.add("price_action")
        reasons.append(f"5M pattern {patterns['labels']}")
    elif patterns["direction"] == "bearish":
        bear_score += 1.0 * weights["price_action"]
        buckets_bear.add("price_action")
        reasons.append(f"5M pattern {patterns['labels']}")

    # Confluence bucket
    if sr == "support":
        bull_score += 1.0 * weights["confluence"]
        buckets_bull.add("confluence")
        reasons.append("Near support zone")
    elif sr == "resistance":
        bear_score += 1.0 * weights["confluence"]
        buckets_bear.add("confluence")
        reasons.append("Near resistance zone")

    if ob == "bullish":
        bull_score += 1.0 * weights["confluence"]
        buckets_bull.add("confluence")
        reasons.append("Bullish order block")
    elif ob == "bearish":
        bear_score += 1.0 * weights["confluence"]
        buckets_bear.add("confluence")
        reasons.append("Bearish order block")

    if breakout_15m in {"bullish", "bearish"} and volume_confirmation(df_5m, breakout_15m):
        if bull_score > bear_score:
            bull_score += 1.0 * weights["volume"]
            buckets_bull.add("volume")
            reasons.append("Volume spike confirms move")
        elif bear_score > bull_score:
            bear_score += 1.0 * weights["volume"]
            buckets_bear.add("volume")
            reasons.append("Volume spike confirms move")

    if breakout_15m != "none" and adx_15m < ADX_MIN_TREND:
        rejected.append("weak_trend_adx_filter")

    if cooldown_filter(df_5m):
        rejected.append("cooldown_after_strong_candle")

    if breakout_15m != "none" and not consolidation_before_breakout(df_15m):
        rejected.append("breakout_without_consolidation")

    if news_risk_active(ts):
        rejected.append("high_impact_news_window")

    if guard.trading_paused():
        rejected.append("risk_guard_pause_active")

    side = "WAIT"
    score = int(round(max(bull_score, bear_score)))

    # Require confluence across multiple categories
    if bull_score >= 6.0 and bull_score > bear_score and len(buckets_bull) >= MIN_CONFIRMATION_BUCKETS:
        side = "BUY"
    elif bear_score >= 6.0 and bear_score > bull_score and len(buckets_bear) >= MIN_CONFIRMATION_BUCKETS:
        side = "SELL"

    if rejected:
        side = "WAIT"

    context = {
        "timestamp": ts,
        "regime": regime,
        "volatility_state": vol_state,
        "bull_score": round(bull_score, 2),
        "bear_score": round(bear_score, 2),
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
        df_5m=df_5m,
        entry=entry,
        current_atr=float(last_5m["atr"]),
        score=score,
        regime=regime,
        vol_state=vol_state,
        adx_value=adx_15m,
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
        entry_row = candles.iloc[0]
        atr_pct_entry = float(entry_row.get("atr_pct", 0.8) or 0.8)
        vol_ma_entry = float(entry_row.get("vol_ma20", 0.0) or 0.0)
        adx_entry = float(entry_row.get("adx", 0.0) or 0.0)
        regime_hint = "trend" if adx_entry >= 25 else "chop"
        fees, slippage = estimate_transaction_cost(entry, exit_price, t["size"], atr_pct_entry, vol_ma_entry, regime_hint)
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
            row = df_5m.iloc[i]
            atr_pct_now = float(row.get("atr_pct", 0.8) or 0.8)
            vol_ma_now = float(row.get("vol_ma20", 0.0) or 0.0)
            regime_hint = "trend" if float(row.get("adx", 0.0) or 0.0) >= 25 else "chop"
            slip_rate = estimate_slippage_rate(atr_pct_now, signal.position_size, vol_ma_now, regime_hint)
            slip = next_open * slip_rate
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

    sl, tp1, tp2, risk_pct, size, trail = build_trade_levels("BUY", up, 100.0, 1.2, 7, "trend", "normal", 28.0, 10000)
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
    if USE_CCXT and ccxt is not None:
        print("Data source: ccxt")
    else:
        print(f"Data source: {EXCHANGE_NAME}-public-rest")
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
