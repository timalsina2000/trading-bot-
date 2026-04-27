import csv
import json
import math
import os
import socket
import statistics
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

try:
    from dotenv import load_dotenv  # optional
except ImportError:
    load_dotenv = None

if load_dotenv:
    load_dotenv()

try:
    import ccxt  # optional
except ImportError:
    ccxt = None

try:
    import requests  # used for Telegram + proxy
except ImportError:
    requests = None

try:
    from pymongo import MongoClient  # optional
except ImportError:
    MongoClient = None

try:
    import websocket  # optional websocket-client package
except ImportError:
    websocket = None


# ============================================================
# CONFIG
# ============================================================
SYMBOL = "BTC/USDT"
EXCHANGE_NAME = os.getenv("EXCHANGE_NAME", "binance").lower()
FALLBACK_EXCHANGES = os.getenv("FALLBACK_EXCHANGES", "binance,bybit")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "300"))
DEFAULT_LIMIT = 1200

# Strategy
STRATEGY_MODE = os.getenv("STRATEGY_MODE", "smc_scalp").lower()
STRATEGY_VERSION = os.getenv("STRATEGY_VERSION", "smc_scalp_v1")
ENTRY_TIMEFRAME = os.getenv("ENTRY_TIMEFRAME", "15m")
TREND_EMA_FAST = 20
TREND_EMA_SLOW = 50
RSI_PERIOD = 14
ATR_PERIOD = 14
ADX_PERIOD = 14
ADX_MIN_TREND = 14.0
RR_TP1 = float(os.getenv("RR_TP1", "2.0"))
RR_TP2 = float(os.getenv("RR_TP2", "3.0"))
RISK_REWARD_1 = RR_TP1
RISK_REWARD_2 = RR_TP2
BASE_ATR_MULTIPLIER = 1.2
CONSOLIDATION_BARS = 8
CONSOLIDATION_ATR_FACTOR = 0.75
STRONG_CANDLE_BODY_RATIO = 0.65
STRONG_CANDLE_ATR_FACTOR = 1.8
STRONG_CANDLE_COOLDOWN_BARS = 1
VOLUME_SPIKE_MULTIPLIER = 1.5
ORDER_BLOCK_LOOKBACK = 30
MIN_CONFIRMATION_BUCKETS = 2
SMC_SWEEP_LOOKBACK = 12
SMC_STRUCTURE_LOOKBACK = 10
SMC_SWEEP_VALID_BARS = 4
SMC_MIN_SCORE = 5
SCALP_RISK_REWARD_1 = RR_TP1
SCALP_RISK_REWARD_2 = RR_TP2
SCALP_MAX_ATR_PCT = 2.0
SCALP_MIN_ATR_PCT = 0.05
MULTI_MIN_CONFIRMATIONS = int(os.getenv("MULTI_MIN_CONFIRMATIONS", "3"))
MULTI_MIN_SCORE = float(os.getenv("MULTI_MIN_SCORE", "6.0"))
STRATEGY_MIN_SCORE = float(os.getenv("STRATEGY_MIN_SCORE", "1.0"))
MIN_STOP_ATR_MULT = float(os.getenv("MIN_STOP_ATR_MULT", "0.45"))
MAX_STOP_ATR_MULT = float(os.getenv("MAX_STOP_ATR_MULT", "4.0"))
MIN_STOP_PCT = float(os.getenv("MIN_STOP_PCT", "0.0007"))
MAX_STOP_PCT = float(os.getenv("MAX_STOP_PCT", "0.025"))

# Risk controls
ACCOUNT_EQUITY = 10_000.0
BASE_RISK_PER_TRADE = 0.006
MAX_RISK_PER_TRADE = 0.012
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
BINANCE_PUBLIC_API = "https://fapi.binance.com/fapi/v1/klines"
BYBIT_PUBLIC_API = "https://api.bybit.com/v5/market/kline"
BINANCE_MARKET_WS_URL = os.getenv(
    "BINANCE_MARKET_WS_URL",
    "wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@kline_1m/btcusdt@kline_5m/btcusdt@kline_15m/btcusdt@kline_1h/btcusdt@bookTicker/btcusdt@depth",
)
REALTIME_PRICE_SOURCE = os.getenv("REALTIME_PRICE_SOURCE", "binance_ws").lower()
RECONNECT_EVERY_LOOPS = 30
LOG_DIR = Path("logs")
SIGNAL_LOG_PATH = LOG_DIR / "signals.csv"
TRADE_LOG_PATH = LOG_DIR / "paper_trades.csv"
BACKTEST_LOG_PATH = LOG_DIR / "backtest_trades.csv"
NEWS_EVENTS_JSON = os.getenv("NEWS_EVENTS_JSON") or None
MODEL_DIR = Path("models")
ML_MODEL_PATH = Path(os.getenv("ML_MODEL_PATH", str(MODEL_DIR / "smc_filter.pkl")))
ML_ENABLED = os.getenv("ML_ENABLED", "0") == "1"
ML_MIN_WIN_PROB = float(os.getenv("ML_MIN_WIN_PROB", "0.60"))
ML_MIN_EXPECTED_R = float(os.getenv("ML_MIN_EXPECTED_R", "0.30"))
MODEL_VERSION = os.getenv("MODEL_VERSION", ML_MODEL_PATH.stem if ML_ENABLED else "none")

# Database
MONGO_URI = os.getenv("MONGO_URI") or None
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "trading_bot")
MONGO_ENABLED = os.getenv("MONGO_ENABLED", "1") == "1"
MONGO_RETRY_SECONDS = int(os.getenv("MONGO_RETRY_SECONDS", "60"))
MONGO_VERBOSE = os.getenv("MONGO_VERBOSE", "0") == "1"
MONGO_SPOOL_PATH = Path(os.getenv("MONGO_SPOOL_PATH", str(LOG_DIR / "mongo_spool.jsonl")))
RUN_TYPE = "backtest" if RUN_BACKTEST else ("paper" if PAPER_MODE else "live")
RUN_ID = os.getenv("RUN_ID", f"{RUN_TYPE}-{pd.Timestamp.now(tz='UTC').strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}")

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
    strategy_name: str = ""
    timeframe: str = ""
    rr: str = ""
    ml_win_probability: Optional[float] = None
    ml_expected_r: Optional[float] = None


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
    features: Dict[str, Any] = field(default_factory=dict)
    strategy_name: str = ""
    timeframe: str = ""
    rr: str = ""


@dataclass
class StrategyVote:
    name: str
    side: str
    score: float
    reasons: List[str]
    reversal: bool = False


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


def format_signal_message(
    signal: Signal,
    symbol: str,
    current_price: Optional[float] = None,
    open_position: Optional[Dict[str, Any]] = None,
) -> str:
    price_line = f"Current price: {current_price}\n" if current_price is not None else ""
    position_line = ""
    if open_position:
        position_line = (
            f"\nOpen position: {open_position.get('state')} {open_position.get('side')} "
            f"entry={open_position.get('entry')} SL={open_position.get('stop_loss')} "
            f"TP1={open_position.get('tp1')} TP2={open_position.get('tp2')} "
            f"uR={open_position.get('unrealized_r')}"
        )
    if signal.action == "WAIT":
        msg = f"WAIT {symbol}\n{price_line}{signal.reason}{position_line}"
        if signal.rejected_reason:
            msg += f"\nFiltered: {signal.rejected_reason}"
        return msg

    return (
        f"{signal.action} {symbol}\n"
        f"Timeframe: {signal.timeframe or ENTRY_TIMEFRAME}\n"
        f"Strategy: {signal.strategy_name or STRATEGY_MODE}\n"
        f"Confidence: {signal.confidence} (score {signal.score})\n"
        f"{price_line}"
        f"Entry: {signal.entry}\n"
        f"SL: {signal.stop_loss}\n"
        f"TP1: {signal.tp1}\n"
        f"TP2: {signal.tp2}\n"
        f"Risk reward: {signal.rr or reward_risk_label()}\n"
        f"Win probability: {round(signal.ml_win_probability * 100, 1) if signal.ml_win_probability is not None else 'n/a'}\n"
        f"Expected R: {round(signal.ml_expected_r, 3) if signal.ml_expected_r is not None else 'n/a'}\n"
        f"Risk%: {round(signal.risk_pct * 100, 2)}\n"
        f"Size: {round(signal.position_size, 6)}\n"
        f"Reason: {signal.reason}"
        f"{position_line}"
    )


# ============================================================
# DATABASE + MODEL STORAGE
# ============================================================
def to_plain_value(value: Any) -> Any:
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, dict):
        return {str(k): to_plain_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_plain_value(v) for v in value]
    return value


def summarize_error(exc: Exception) -> str:
    text = str(exc).replace("\n", " ")
    if "SSL handshake failed" in text:
        return "SSL handshake failed while connecting to MongoDB Atlas"
    if "timed out" in text.lower() or "timeout" in text.lower():
        return "MongoDB connection timed out"
    return text[:220]


def signal_to_document(signal: Signal, context: Dict[str, object]) -> Dict[str, Any]:
    return {
        "symbol": SYMBOL,
        "strategy": STRATEGY_MODE,
        "strategy_version": STRATEGY_VERSION,
        "model_version": MODEL_VERSION,
        "run_type": RUN_TYPE,
        "run_id": RUN_ID,
        "timestamp": to_plain_value(context.get("timestamp")),
        "current_price": context.get("current_price"),
        "current_price_source": context.get("current_price_source"),
        "candle_close_price": context.get("candle_close_price"),
        "action": signal.action,
        "strategy_name": signal.strategy_name or context.get("strategy_name"),
        "timeframe": signal.timeframe or context.get("timeframe"),
        "confidence": signal.confidence,
        "score": signal.score,
        "entry": signal.entry,
        "stop_loss": signal.stop_loss,
        "tp1": signal.tp1,
        "tp2": signal.tp2,
        "rr": signal.rr or context.get("rr"),
        "ml_win_probability": signal.ml_win_probability,
        "ml_expected_r": signal.ml_expected_r,
        "risk_pct": signal.risk_pct,
        "position_size": signal.position_size,
        "trailing_distance": signal.trailing_distance,
        "reason": signal.reason,
        "rejected_reason": signal.rejected_reason,
        "context": to_plain_value(context),
        "features": to_plain_value(context.get("features", {})),
        "live_market": to_plain_value(context.get("live_market", {})),
        "open_position": to_plain_value(context.get("open_position", {})),
        "ml_prediction": to_plain_value(context.get("ml_prediction", {})),
        "created_at": pd.Timestamp.now(tz="UTC").isoformat(),
    }


def trade_to_document(trade: TradeResult, path: Path) -> Dict[str, Any]:
    return {
        "symbol": SYMBOL,
        "strategy": STRATEGY_MODE,
        "strategy_version": STRATEGY_VERSION,
        "model_version": MODEL_VERSION,
        "run_type": RUN_TYPE,
        "run_id": RUN_ID,
        "log_path": str(path),
        "side": trade.side,
        "strategy_name": trade.strategy_name,
        "timeframe": trade.timeframe,
        "entry_time": to_plain_value(trade.entry_time),
        "exit_time": to_plain_value(trade.exit_time),
        "entry_price": trade.entry_price,
        "exit_price": trade.exit_price,
        "stop_loss": trade.stop_loss,
        "tp1": trade.tp1,
        "tp2": trade.tp2,
        "rr": trade.rr,
        "bars_held": trade.bars_held,
        "pnl": trade.pnl,
        "pnl_pct": trade.pnl_pct,
        "r_multiple": trade.r_multiple,
        "result": trade.result,
        "reason": trade.reason,
        "features": to_plain_value(trade.features),
        "created_at": pd.Timestamp.now(tz="UTC").isoformat(),
    }


class MongoTradeStore:
    def __init__(self) -> None:
        self.configured = bool(MONGO_ENABLED and MONGO_URI and MongoClient is not None)
        self.enabled = self.configured
        self.client = None
        self.db = None
        self.connect_attempted = False
        self.last_connect_attempt = 0.0

    def connect(self) -> bool:
        if not self.configured:
            return False
        if self.db is not None:
            return True
        now = time.time()
        if self.connect_attempted and now - self.last_connect_attempt < MONGO_RETRY_SECONDS:
            return False
        self.connect_attempted = True
        self.last_connect_attempt = now
        try:
            self.client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
            self.client.admin.command("ping")
            self.db = self.client[MONGO_DB_NAME]
            self.enabled = True
            print(f"[MongoDB] Connected db={MONGO_DB_NAME}")
            self.flush_spool()
            return True
        except Exception as exc:
            print(f"[MongoDB] Connect failed, will retry: {summarize_error(exc)}")
            self.enabled = False
            return False

    def insert(self, collection: str, document: Dict[str, Any]) -> None:
        if not self.connect():
            self.spool(collection, document)
            return
        try:
            self.db[collection].insert_one(to_plain_value(document))
            if MONGO_VERBOSE:
                print(f"[MongoDB] Inserted {collection}")
        except Exception as exc:
            print(f"[MongoDB] Insert failed for {collection}: {summarize_error(exc)}")
            self.spool(collection, document)

    def spool(self, collection: str, document: Dict[str, Any]) -> None:
        try:
            ensure_logs_dir()
            payload = {
                "collection": collection,
                "document": to_plain_value(document),
                "spooled_at": pd.Timestamp.now(tz="UTC").isoformat(),
            }
            with MONGO_SPOOL_PATH.open("a", encoding="utf-8") as f:
                f.write(json.dumps(payload, default=str) + "\n")
            if MONGO_VERBOSE:
                print(f"[MongoDB] Spooled {collection} -> {MONGO_SPOOL_PATH}")
        except Exception as exc:
            print(f"[MongoDB] Spool failed: {summarize_error(exc)}")

    def flush_spool(self) -> None:
        if self.db is None or not MONGO_SPOOL_PATH.exists():
            return
        remaining = []
        flushed = 0
        try:
            with MONGO_SPOOL_PATH.open("r", encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    payload = json.loads(line)
                    collection = payload.get("collection")
                    document = payload.get("document")
                    if not collection or not document:
                        continue
                    try:
                        self.db[collection].insert_one(document)
                        flushed += 1
                    except Exception:
                        remaining.append(line)
            if remaining:
                with MONGO_SPOOL_PATH.open("w", encoding="utf-8") as f:
                    f.writelines(remaining)
            else:
                MONGO_SPOOL_PATH.unlink()
            if flushed:
                print(f"[MongoDB] Flushed {flushed} spooled writes")
        except Exception as exc:
            print(f"[MongoDB] Spool flush failed: {summarize_error(exc)}")

    def save_signal(self, signal: Signal, context: Dict[str, object]) -> None:
        self.insert("signals", signal_to_document(signal, context))

    def save_trade(self, trade: TradeResult, path: Path) -> None:
        self.insert("trades", trade_to_document(trade, path))


mongo_store = MongoTradeStore()


# ============================================================
# REAL-TIME PRICE STREAM
# ============================================================
class BinanceMarketStream:
    def __init__(self, url: str) -> None:
        self.url = url
        self.latest_price: Optional[float] = None
        self.latest_event_time: Optional[pd.Timestamp] = None
        self.latest_trade: Dict[str, Any] = {}
        self.klines: Dict[str, Dict[str, Any]] = {}
        self.order_book: Dict[str, Any] = {}
        self.depth_update: Dict[str, Any] = {}
        self.connected = False
        self.started = False
        self.lock = threading.Lock()

    def start(self) -> None:
        if self.started:
            return
        if websocket is None:
            print("[Binance WS] Disabled: websocket-client is not installed")
            return
        self.started = True
        thread = threading.Thread(target=self._run_forever, daemon=True)
        thread.start()

    def get_price(self) -> Optional[float]:
        with self.lock:
            return self.latest_price

    def get_snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "trade": dict(self.latest_trade),
                "klines": {tf: dict(values) for tf, values in self.klines.items()},
                "order_book": dict(self.order_book),
                "depth_update": dict(self.depth_update),
            }

    def _run_forever(self) -> None:
        while True:
            try:
                app = websocket.WebSocketApp(
                    self.url,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                app.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                print(f"[Binance WS] Error: {exc}")
            time.sleep(5)

    def _on_open(self, _ws) -> None:
        self.connected = True
        print("[Binance WS] Connected market stream")

    def _on_close(self, _ws, _status_code, _message) -> None:
        self.connected = False
        print("[Binance WS] Disconnected")

    def _on_error(self, _ws, error) -> None:
        self.connected = False
        print(f"[Binance WS] Error: {error}")

    def _on_message(self, _ws, message: str) -> None:
        try:
            payload = json.loads(message)
            data = payload.get("data", payload)
            event_type = data.get("e")
            if event_type == "trade":
                self._handle_trade(data)
            elif event_type == "kline":
                self._handle_kline(data)
            elif event_type == "bookTicker" or {"b", "B", "a", "A"}.issubset(data.keys()):
                self._handle_book_ticker(data)
            elif event_type == "depthUpdate":
                self._handle_depth(data)
        except Exception as exc:
            print(f"[Binance WS] Bad message: {exc}")

    def _handle_trade(self, payload: Dict[str, Any]) -> None:
        price = float(payload.get("p"))
        quantity = float(payload.get("q", 0.0) or 0.0)
        event_ms = payload.get("T") or payload.get("E")
        event_time = pd.to_datetime(event_ms, unit="ms", utc=True) if event_ms else pd.Timestamp.now(tz="UTC")
        with self.lock:
            self.latest_price = round(price, 2)
            self.latest_event_time = event_time
            self.latest_trade = {
                "price": round(price, 2),
                "quantity": quantity,
                "trade_time": event_time,
            }

    def _handle_kline(self, payload: Dict[str, Any]) -> None:
        kline = payload.get("k", {})
        interval = kline.get("i")
        if not interval:
            return
        close_price = float(kline.get("c"))
        kline_doc = {
            "open_time": pd.to_datetime(kline.get("t"), unit="ms", utc=True),
            "close_time": pd.to_datetime(kline.get("T"), unit="ms", utc=True),
            "open": float(kline.get("o")),
            "high": float(kline.get("h")),
            "low": float(kline.get("l")),
            "close": close_price,
            "volume": float(kline.get("v")),
            "is_closed": bool(kline.get("x")),
        }
        with self.lock:
            self.klines[interval] = kline_doc
            self.latest_price = round(close_price, 2)
            self.latest_event_time = kline_doc["close_time"]

    def _handle_depth(self, payload: Dict[str, Any]) -> None:
        bids = payload.get("b", [])
        asks = payload.get("a", [])
        event_ms = payload.get("E")
        event_time = pd.to_datetime(event_ms, unit="ms", utc=True) if event_ms else pd.Timestamp.now(tz="UTC")
        with self.lock:
            self.depth_update = {
                "event_time": event_time,
                "bids": [[float(price), float(qty)] for price, qty in bids[:10]],
                "asks": [[float(price), float(qty)] for price, qty in asks[:10]],
            }

    def _handle_book_ticker(self, payload: Dict[str, Any]) -> None:
        event_ms = payload.get("E") or payload.get("T")
        event_time = pd.to_datetime(event_ms, unit="ms", utc=True) if event_ms else pd.Timestamp.now(tz="UTC")
        with self.lock:
            self.order_book = {
                "event_time": event_time,
                "best_bid": float(payload.get("b")),
                "best_bid_qty": float(payload.get("B")),
                "best_ask": float(payload.get("a")),
                "best_ask_qty": float(payload.get("A")),
            }

binance_market_stream = BinanceMarketStream(BINANCE_MARKET_WS_URL)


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
    ml_prediction = context.get("ml_prediction") if isinstance(context.get("ml_prediction"), dict) else {}
    row = {
        "timestamp": context.get("timestamp"),
        "symbol": SYMBOL,
        "current_price": context.get("current_price"),
        "current_price_source": context.get("current_price_source"),
        "candle_close_price": context.get("candle_close_price"),
        "action": signal.action,
        "strategy_name": signal.strategy_name or context.get("strategy_name"),
        "timeframe": signal.timeframe or context.get("timeframe"),
        "confidence": signal.confidence,
        "score": signal.score,
        "entry": signal.entry,
        "stop_loss": signal.stop_loss,
        "tp1": signal.tp1,
        "tp2": signal.tp2,
        "rr": signal.rr or context.get("rr"),
        "ml_win_probability": signal.ml_win_probability if signal.ml_win_probability is not None else ml_prediction.get("win_probability"),
        "ml_expected_r": signal.ml_expected_r if signal.ml_expected_r is not None else ml_prediction.get("expected_r"),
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
    mongo_store.save_signal(signal, context)


def log_trade(trade: TradeResult, path: Path = TRADE_LOG_PATH) -> None:
    row = {
        "side": trade.side,
        "strategy_name": trade.strategy_name,
        "timeframe": trade.timeframe,
        "entry_time": trade.entry_time,
        "exit_time": trade.exit_time,
        "entry_price": trade.entry_price,
        "exit_price": trade.exit_price,
        "stop_loss": trade.stop_loss,
        "tp1": trade.tp1,
        "tp2": trade.tp2,
        "rr": trade.rr,
        "bars_held": trade.bars_held,
        "pnl": trade.pnl,
        "pnl_pct": trade.pnl_pct,
        "r_multiple": trade.r_multiple,
        "result": trade.result,
        "reason": trade.reason,
    }
    append_csv_row(path, list(row.keys()), row)
    mongo_store.save_trade(trade, path)


# ============================================================
# HELPERS
# ============================================================
def normalize_symbol_for_public_api(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def resolve_current_price(fallback_price: Optional[float]) -> Optional[float]:
    if not RUN_BACKTEST and REALTIME_PRICE_SOURCE == "binance_ws":
        return binance_market_stream.get_price() or fallback_price
    return fallback_price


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


def get_public_client(name: str):
    exchange_name = name.lower()
    if exchange_name == "binance":
        return BinancePublicClient()
    if exchange_name == "bybit":
        return BybitPublicClient()
    raise ValueError(f"Unsupported exchange for public REST fallback: {name}")


def get_exchange_fallback_order(primary: str) -> List[str]:
    supported = {"bybit", "binance"}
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
    if exchange_name not in {"binance", "bybit"}:
        raise ValueError(f"Unsupported exchange: {name}. Use 'binance' or 'bybit'.")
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
    df = drop_incomplete_candles(df, timeframe)
    return add_indicators(df)


def drop_incomplete_candles(df: pd.DataFrame, timeframe: str, now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    if df.empty:
        return df
    current_time = now or pd.Timestamp.now(tz="UTC")
    candle_seconds = timeframe_to_seconds(timeframe)
    out = df.copy()
    close_time = out["timestamp"] + pd.to_timedelta(candle_seconds, unit="s")
    return out[close_time <= current_time].reset_index(drop=True)


def resample_ohlcv(df_5m: pd.DataFrame, rule: str) -> pd.DataFrame:
    raw = df_5m[["timestamp", "open", "high", "low", "close", "volume"]].copy()
    raw = raw.set_index("timestamp")
    agg = raw.resample(rule, label="right", closed="left").agg(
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


def liquidity_sweep(df: pd.DataFrame, lookback: int = SMC_SWEEP_LOOKBACK) -> str:
    validate_dataframe(df, "liquidity_sweep")
    if len(df) < lookback + 2:
        return "none"

    last = df.iloc[-1]
    prior = df.iloc[-lookback - 1 : -1]
    prior_high = float(prior["high"].max())
    prior_low = float(prior["low"].min())

    swept_low = float(last["low"]) < prior_low and float(last["close"]) > prior_low
    swept_high = float(last["high"]) > prior_high and float(last["close"]) < prior_high
    if swept_low:
        return "bullish"
    if swept_high:
        return "bearish"
    return "none"


def recent_liquidity_sweep(df: pd.DataFrame, direction: str, max_bars: int = SMC_SWEEP_VALID_BARS) -> bool:
    if direction not in {"bullish", "bearish"}:
        return False
    validate_dataframe(df, "recent_liquidity_sweep")
    start = max(0, len(df) - max_bars)
    for i in range(start, len(df)):
        if liquidity_sweep(df.iloc[: i + 1], SMC_SWEEP_LOOKBACK) == direction:
            return True
    return False


def market_structure_shift(df: pd.DataFrame, lookback: int = SMC_STRUCTURE_LOOKBACK) -> str:
    validate_dataframe(df, "market_structure_shift")
    if len(df) < lookback + 2:
        return "none"

    last = df.iloc[-1]
    prior = df.iloc[-lookback - 1 : -1]
    prior_high = float(prior["high"].max())
    prior_low = float(prior["low"].min())

    if float(last["close"]) > prior_high:
        return "bullish"
    if float(last["close"]) < prior_low:
        return "bearish"
    return "none"


def fair_value_gap_signal(df: pd.DataFrame) -> str:
    validate_dataframe(df, "fair_value_gap_signal")
    if len(df) < 3:
        return "none"

    first = df.iloc[-3]
    last = df.iloc[-1]
    atr_val = float(last.get("atr", 0.0) or 0.0)
    min_gap = max(atr_val * 0.12, float(last["close"]) * 0.00025)

    bullish_gap = float(last["low"]) > float(first["high"])
    bearish_gap = float(last["high"]) < float(first["low"])
    if bullish_gap and float(last["low"]) - float(first["high"]) >= min_gap:
        return "bullish"
    if bearish_gap and float(first["low"]) - float(last["high"]) >= min_gap:
        return "bearish"
    return "none"


def smc_order_block_zone(df: pd.DataFrame, direction: str, lookback: int = ORDER_BLOCK_LOOKBACK) -> Optional[Dict[str, float]]:
    validate_dataframe(df, "smc_order_block_zone")
    if direction not in {"bullish", "bearish"} or len(df) < 12:
        return None

    look = df.tail(max(lookback, 20)).copy()
    atr_mean = look["atr"].dropna().tail(20).mean()
    if pd.isna(atr_mean) or atr_mean <= 0:
        return None

    for i in range(len(look) - 4, 1, -1):
        candle = look.iloc[i]
        impulse = look.iloc[i + 1 : min(i + 4, len(look))]
        if len(impulse) < 2:
            continue

        impulse_move = float(impulse["close"].iloc[-1] - candle["close"])
        impulse_ok = abs(impulse_move) >= atr_mean * 1.05
        if not impulse_ok:
            continue

        bearish_candle = float(candle["close"]) < float(candle["open"])
        bullish_candle = float(candle["close"]) > float(candle["open"])
        if direction == "bullish" and bearish_candle and impulse_move > 0:
            return {
                "low": float(candle["low"]),
                "high": float(candle["open"]),
                "mid": float((candle["low"] + candle["open"]) / 2),
            }
        if direction == "bearish" and bullish_candle and impulse_move < 0:
            return {
                "low": float(candle["open"]),
                "high": float(candle["high"]),
                "mid": float((candle["open"] + candle["high"]) / 2),
            }
    return None


def in_premium_discount(df: pd.DataFrame, direction: str, lookback: int = 48) -> bool:
    validate_dataframe(df, "in_premium_discount")
    look = df.tail(lookback)
    if len(look) < 10:
        return False
    low = float(look["low"].min())
    high = float(look["high"].max())
    close = float(look.iloc[-1]["close"])
    pos = safe_div(close - low, max(high - low, 1e-9))
    if direction == "bullish":
        return pos <= 0.62
    if direction == "bearish":
        return pos >= 0.38
    return False


def smc_scalp_levels(
    side: str,
    df_5m: pd.DataFrame,
    entry: float,
    current_atr: float,
    score: int,
    equity: float,
) -> Tuple[float, float, float, float, float, float]:
    safe_atr = current_atr if pd.notna(current_atr) and current_atr > 0 else entry * 0.0015
    recent = df_5m.tail(max(SMC_SWEEP_LOOKBACK + 2, 20))
    ob = smc_order_block_zone(df_5m, "bullish" if side == "BUY" else "bearish")

    if side == "BUY":
        sweep_low = float(recent["low"].min())
        ob_low = ob["low"] if ob else sweep_low
        sl = min(sweep_low, ob_low) - safe_atr * 0.18
        min_sl = entry - max(safe_atr * 1.15, entry * 0.001)
        sl = min(sl, min_sl)
        if sl >= entry:
            sl = entry - max(safe_atr * 1.0, entry * 0.001)
        risk_distance = max(entry - sl, entry * 0.0008)
        tp1 = entry + risk_distance * SCALP_RISK_REWARD_1
        tp2 = entry + risk_distance * SCALP_RISK_REWARD_2
    elif side == "SELL":
        sweep_high = float(recent["high"].max())
        ob_high = ob["high"] if ob else sweep_high
        sl = max(sweep_high, ob_high) + safe_atr * 0.18
        min_sl = entry + max(safe_atr * 1.15, entry * 0.001)
        sl = max(sl, min_sl)
        if sl <= entry:
            sl = entry + max(safe_atr * 1.0, entry * 0.001)
        risk_distance = max(sl - entry, entry * 0.0008)
        tp1 = entry - risk_distance * SCALP_RISK_REWARD_1
        tp2 = entry - risk_distance * SCALP_RISK_REWARD_2
    else:
        raise ValueError("side must be BUY or SELL")

    risk_pct = min(dynamic_risk_pct(score, "normal", "trend", 24.0), MAX_RISK_PER_TRADE)
    risk_amount = equity * risk_pct
    position_size = safe_div(risk_amount, risk_distance)
    trailing_dist = max(safe_atr * 0.75, risk_distance * 0.45)
    return round(sl, 2), round(tp1, 2), round(tp2, 2), risk_pct, max(position_size, 0.0), round(trailing_dist, 2)


def volume_z_score(last_row: pd.Series) -> float:
    vol_ma = float(last_row.get("vol_ma20", 0.0) or 0.0)
    vol_std = float(last_row.get("vol_std20", 0.0) or 0.0)
    if vol_ma <= 0:
        return 0.0
    denom = vol_std if vol_std > 0 else vol_ma
    return safe_div(float(last_row.get("volume", 0.0) or 0.0) - vol_ma, denom)


def encode_direction(value: str) -> int:
    if value == "bullish":
        return 1
    if value == "bearish":
        return -1
    return 0


def build_smc_feature_snapshot(data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
    df_5m = data["5m"]
    df_15m = data["15m"]
    df_1h = data["1h"]
    df_4h = data["4h"]
    last_5m = df_5m.iloc[-1]
    last_15m = df_15m.iloc[-1]
    pattern = candle_patterns(df_5m)
    mss = market_structure_shift(df_5m)
    fvg = fair_value_gap_signal(df_5m)
    bull_ob = smc_order_block_zone(df_5m, "bullish")
    bear_ob = smc_order_block_zone(df_5m, "bearish")
    bias_1h = trend_bias(df_1h)
    bias_4h = trend_bias(df_4h)
    regime = market_regime(df_15m)

    close = float(last_5m["close"])
    support, resistance = nearest_structural_levels(df_15m, lookback=80)
    support_dist_atr = 0.0
    resistance_dist_atr = 0.0
    atr_val = float(last_5m.get("atr", 0.0) or 0.0)
    if atr_val > 0 and support is not None:
        support_dist_atr = safe_div(close - support, atr_val)
    if atr_val > 0 and resistance is not None:
        resistance_dist_atr = safe_div(resistance - close, atr_val)

    return {
        "timestamp": pd.Timestamp(last_5m["timestamp"]),
        "close": close,
        "atr": atr_val,
        "atr_pct": float(last_5m.get("atr_pct", 0.0) or 0.0),
        "rsi_15m": float(last_15m.get("rsi", 50.0) or 50.0),
        "adx_15m": float(last_15m.get("adx", 0.0) or 0.0),
        "macd_hist_15m": float(last_15m.get("macd_hist", 0.0) or 0.0),
        "volume_z": volume_z_score(last_5m),
        "body_ratio": float(last_5m.get("body_ratio", 0.0) or 0.0),
        "range_atr": safe_div(float(last_5m.get("range", 0.0) or 0.0), max(atr_val, 1e-9)),
        "mss": mss,
        "fvg": fvg,
        "pattern_direction": pattern["direction"],
        "bias_1h": bias_1h,
        "bias_4h": bias_4h,
        "regime": regime,
        "bullish_sweep_recent": recent_liquidity_sweep(df_5m, "bullish"),
        "bearish_sweep_recent": recent_liquidity_sweep(df_5m, "bearish"),
        "bullish_ob_present": bull_ob is not None,
        "bearish_ob_present": bear_ob is not None,
        "bullish_discount": in_premium_discount(df_5m, "bullish"),
        "bearish_premium": in_premium_discount(df_5m, "bearish"),
        "support_dist_atr": support_dist_atr,
        "resistance_dist_atr": resistance_dist_atr,
    }


ML_FEATURE_COLUMNS = [
    "side_sign",
    "setup_score",
    "opposite_score",
    "atr_pct",
    "rsi_15m",
    "adx_15m",
    "macd_hist_15m",
    "volume_z",
    "body_ratio",
    "range_atr",
    "mss_aligned",
    "fvg_aligned",
    "pattern_aligned",
    "sweep_aligned",
    "order_block_aligned",
    "premium_discount_aligned",
    "bias_1h_aligned",
    "bias_4h_aligned",
    "support_dist_atr",
    "resistance_dist_atr",
]


def build_ml_features(snapshot: Dict[str, Any], side: str, bull_score: int, bear_score: int) -> Dict[str, float]:
    bullish = side == "BUY"
    direction = "bullish" if bullish else "bearish"
    return {
        "side_sign": 1.0 if bullish else -1.0,
        "setup_score": float(bull_score if bullish else bear_score),
        "opposite_score": float(bear_score if bullish else bull_score),
        "atr_pct": float(snapshot.get("atr_pct", 0.0) or 0.0),
        "rsi_15m": float(snapshot.get("rsi_15m", 50.0) or 50.0),
        "adx_15m": float(snapshot.get("adx_15m", 0.0) or 0.0),
        "macd_hist_15m": float(snapshot.get("macd_hist_15m", 0.0) or 0.0),
        "volume_z": float(snapshot.get("volume_z", 0.0) or 0.0),
        "body_ratio": float(snapshot.get("body_ratio", 0.0) or 0.0),
        "range_atr": float(snapshot.get("range_atr", 0.0) or 0.0),
        "mss_aligned": 1.0 if snapshot.get("mss") == direction else 0.0,
        "fvg_aligned": 1.0 if snapshot.get("fvg") == direction else 0.0,
        "pattern_aligned": 1.0 if snapshot.get("pattern_direction") == direction else 0.0,
        "sweep_aligned": 1.0 if snapshot.get(f"{direction}_sweep_recent") else 0.0,
        "order_block_aligned": 1.0 if snapshot.get(f"{direction}_ob_present") else 0.0,
        "premium_discount_aligned": 1.0 if snapshot.get("bullish_discount" if bullish else "bearish_premium") else 0.0,
        "bias_1h_aligned": 1.0 if snapshot.get("bias_1h") in {direction, "range"} else 0.0,
        "bias_4h_aligned": 1.0 if snapshot.get("bias_4h") in {direction, "range"} else 0.0,
        "support_dist_atr": float(snapshot.get("support_dist_atr", 0.0) or 0.0),
        "resistance_dist_atr": float(snapshot.get("resistance_dist_atr", 0.0) or 0.0),
    }


class MLDecisionFilter:
    def __init__(self) -> None:
        self.enabled = ML_ENABLED
        self.model = None
        self.feature_columns = ML_FEATURE_COLUMNS
        if not self.enabled:
            return
        if not ML_MODEL_PATH.exists():
            print(f"[ML] Disabled: model file not found at {ML_MODEL_PATH}")
            self.enabled = False
            return
        try:
            import pickle

            with ML_MODEL_PATH.open("rb") as f:
                payload = pickle.load(f)
            self.model = payload
            self.feature_columns = payload.get("feature_columns", ML_FEATURE_COLUMNS)
        except Exception as exc:
            print(f"[ML] Disabled: {exc}")
            self.enabled = False

    def predict(self, features: Dict[str, float]) -> Dict[str, Any]:
        if not self.enabled or self.model is None:
            return {"enabled": False, "decision": "passive"}
        row = [[float(features.get(col, 0.0) or 0.0) for col in self.feature_columns]]
        classifier = self.model.get("classifier")
        regressor = self.model.get("regressor")
        win_prob = None
        expected_r = None
        if classifier is not None and hasattr(classifier, "predict_proba"):
            win_prob = float(classifier.predict_proba(row)[0][1])
        if regressor is not None and hasattr(regressor, "predict"):
            expected_r = float(regressor.predict(row)[0])

        decision = "take"
        if win_prob is not None and win_prob < ML_MIN_WIN_PROB:
            decision = "skip"
        if expected_r is not None and expected_r < ML_MIN_EXPECTED_R:
            decision = "skip"
        return {
            "enabled": True,
            "decision": decision,
            "win_probability": win_prob,
            "expected_r": expected_r,
            "min_win_probability": ML_MIN_WIN_PROB,
            "min_expected_r": ML_MIN_EXPECTED_R,
        }


ml_filter = MLDecisionFilter()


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


class StrategyStats:
    def __init__(self) -> None:
        self.by_regime: Dict[str, List[float]] = {"trend": [], "chop": []}

    def normalize_regime(self, regime: str) -> str:
        if "trend" in regime:
            return "trend"
        return "chop"

    def update(self, trade: TradeResult, regime: str) -> None:
        key = self.normalize_regime(regime)
        self.by_regime[key].append(1.0 if trade.result == "WIN" else 0.0)

    def win_rate(self, regime: str) -> Optional[float]:
        vals = self.by_regime.get(self.normalize_regime(regime), [])
        return round(sum(vals) / len(vals), 3) if len(vals) >= 10 else None

    def summary(self) -> str:
        parts = []
        for regime, vals in self.by_regime.items():
            if len(vals) >= 10:
                wr = round(sum(vals) / len(vals) * 100, 1)
                parts.append(f"{regime}: {wr}% ({len(vals)} trades)")
            else:
                parts.append(f"{regime}: insufficient data ({len(vals)} trades)")
        return " | ".join(parts)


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
    if side == "BUY":
        return entry + risk_distance * RR_TP1, entry + risk_distance * RR_TP2
    return entry - risk_distance * RR_TP1, entry - risk_distance * RR_TP2


def reward_risk_label() -> str:
    return f"1:{RR_TP1:g} / 1:{RR_TP2:g}"


def validate_stop_distance(entry: float, stop_loss: float, atr_value: float) -> Optional[str]:
    risk_distance = abs(entry - stop_loss)
    risk_pct = safe_div(risk_distance, max(entry, 1e-9))
    if risk_pct < MIN_STOP_PCT:
        return "stop_loss_too_tight"
    if risk_pct > MAX_STOP_PCT:
        return "stop_loss_too_wide"
    if atr_value > 0:
        atr_mult = risk_distance / atr_value
        if atr_mult < MIN_STOP_ATR_MULT:
            return "stop_loss_too_tight_vs_atr"
        if atr_mult > MAX_STOP_ATR_MULT:
            return "stop_loss_too_wide_vs_atr"
    return None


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
    if side == "BUY" and sl >= entry:
        print(f"[Warning] SL {sl} >= entry {entry} for BUY, correcting")
        sl = entry - max(safe_atr * 1.0, entry * 0.001)
    elif side == "SELL" and sl <= entry:
        print(f"[Warning] SL {sl} <= entry {entry} for SELL, correcting")
        sl = entry + max(safe_atr * 1.0, entry * 0.001)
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
def analyze_smc_scalp(data: Dict[str, pd.DataFrame], guard: RiskGuard) -> Tuple[Signal, Dict[str, object]]:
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
    bias_1h = trend_bias(df_1h)
    bias_4h = trend_bias(df_4h)

    mss = market_structure_shift(df_5m)
    fvg = fair_value_gap_signal(df_5m)
    pattern = candle_patterns(df_5m)
    bull_ob = smc_order_block_zone(df_5m, "bullish")
    bear_ob = smc_order_block_zone(df_5m, "bearish")
    feature_snapshot = build_smc_feature_snapshot(data)

    reasons: List[str] = []
    rejected: List[str] = []
    bull_score = 0
    bear_score = 0

    def add(direction: str, points: int, reason: str) -> None:
        nonlocal bull_score, bear_score
        if direction == "bullish":
            bull_score += points
        elif direction == "bearish":
            bear_score += points
        reasons.append(reason)

    for direction, side_biases in (
        ("bullish", {"bullish", "range"}),
        ("bearish", {"bearish", "range"}),
    ):
        if recent_liquidity_sweep(df_5m, direction):
            add(direction, 3, f"SMC {direction} liquidity sweep")
        if mss == direction:
            add(direction, 3, f"SMC {direction} structure shift")
        if fvg == direction:
            add(direction, 1, f"SMC {direction} fair value gap")
        if pattern["direction"] == direction:
            add(direction, 1, f"5M {direction} rejection candle")
        if direction == "bullish" and bull_ob:
            add(direction, 1, "Bullish order block nearby")
        if direction == "bearish" and bear_ob:
            add(direction, 1, "Bearish order block nearby")
        if in_premium_discount(df_5m, direction):
            add(direction, 1, "Premium/discount aligned")
        if bias_1h in side_biases:
            add(direction, 1, f"1H bias allows {direction} scalp")
        if bias_4h in side_biases:
            add(direction, 1, f"4H bias allows {direction} scalp")

    if volume_confirmation(df_5m, "bullish") and bull_score > bear_score:
        add("bullish", 1, "Volume confirms bullish displacement")
    elif volume_confirmation(df_5m, "bearish") and bear_score > bull_score:
        add("bearish", 1, "Volume confirms bearish displacement")

    atr_pct = float(last_5m.get("atr_pct", 0.0) or 0.0)
    if atr_pct < SCALP_MIN_ATR_PCT:
        rejected.append("scalp_volatility_too_low")
    if atr_pct > SCALP_MAX_ATR_PCT:
        rejected.append("scalp_volatility_too_high")
    if ts.hour in {1, 2, 3, 4}:
        rejected.append("low_liquidity_hours")
    if cooldown_filter(df_5m):
        rejected.append("cooldown_after_strong_candle")
    if news_risk_active(ts):
        rejected.append("high_impact_news_window")
    if guard.trading_paused():
        rejected.append("risk_guard_pause_active")
    current_drawdown = safe_div(guard.start_equity - guard.equity, guard.start_equity)
    if current_drawdown > MAX_DRAWDOWN_PCT * 0.85:
        rejected.append("equity_protection_active")

    min_score_required = 5 if regime == "trend" else 7
    side = "WAIT"
    score = max(bull_score, bear_score)
    if (
        bull_score >= min_score_required
        and bull_score >= bear_score + 2
        and recent_liquidity_sweep(df_5m, "bullish")
    ):
        side = "BUY"
    elif (
        bear_score >= min_score_required
        and bear_score >= bull_score + 2
        and recent_liquidity_sweep(df_5m, "bearish")
    ):
        side = "SELL"

    if rejected:
        side = "WAIT"

    ml_features: Dict[str, float] = {}
    ml_prediction: Dict[str, Any] = {"enabled": False, "decision": "passive"}
    if side in {"BUY", "SELL"}:
        ml_features = build_ml_features(feature_snapshot, side, bull_score, bear_score)
        ml_prediction = ml_filter.predict(ml_features)
        if ml_prediction.get("decision") == "skip":
            rejected.append("ml_filter_skip")
            side = "WAIT"

    context = {
        "timestamp": ts,
        "current_price": round(float(last_5m["close"]), 2),
        "regime": f"smc_scalp_{regime}",
        "volatility_state": vol_state,
        "bull_score": bull_score,
        "bear_score": bear_score,
        "features": {**feature_snapshot, **ml_features},
        "ml_prediction": ml_prediction,
    }

    if side == "WAIT":
        return Signal(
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
            reason=" | ".join(reasons) if reasons else "No valid SMC scalp setup",
            rejected_reason=" | ".join(rejected),
        ), context

    entry = round(float(last_5m["close"]), 2)
    sl, tp1, tp2, risk_pct, pos_size, trailing_dist = smc_scalp_levels(
        side=side,
        df_5m=df_5m,
        entry=entry,
        current_atr=float(last_5m["atr"]),
        score=score,
        equity=guard.equity,
    )
    return Signal(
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
        strategy_name="SMC scalping",
        timeframe="5m",
        rr=reward_risk_label(),
        ml_win_probability=ml_prediction.get("win_probability"),
        ml_expected_r=ml_prediction.get("expected_r"),
    ), context


def entry_dataframe(data: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    if ENTRY_TIMEFRAME not in data:
        raise ValueError(f"ENTRY_TIMEFRAME={ENTRY_TIMEFRAME} is not available. Use one of {sorted(data.keys())}.")
    return data[ENTRY_TIMEFRAME]


def vote_smc(df_entry: pd.DataFrame, bias_1h: str, bias_4h: str) -> StrategyVote:
    mss = market_structure_shift(df_entry)
    fvg = fair_value_gap_signal(df_entry)
    bull_ob = smc_order_block_zone(df_entry, "bullish")
    bear_ob = smc_order_block_zone(df_entry, "bearish")
    bull = 0.0
    bear = 0.0
    reasons_bull: List[str] = []
    reasons_bear: List[str] = []

    if recent_liquidity_sweep(df_entry, "bullish"):
        bull += 2.0
        reasons_bull.append(f"{ENTRY_TIMEFRAME} bullish liquidity sweep")
    if recent_liquidity_sweep(df_entry, "bearish"):
        bear += 2.0
        reasons_bear.append(f"{ENTRY_TIMEFRAME} bearish liquidity sweep")
    if mss == "bullish":
        bull += 2.0
        reasons_bull.append(f"{ENTRY_TIMEFRAME} bullish market structure shift")
    elif mss == "bearish":
        bear += 2.0
        reasons_bear.append(f"{ENTRY_TIMEFRAME} bearish market structure shift")
    if fvg == "bullish":
        bull += 1.0
        reasons_bull.append("bullish fair value gap")
    elif fvg == "bearish":
        bear += 1.0
        reasons_bear.append("bearish fair value gap")
    if bull_ob:
        bull += 1.0
        reasons_bull.append("price near bullish order block")
    if bear_ob:
        bear += 1.0
        reasons_bear.append("price near bearish order block")
    if bias_1h in {"bullish", "range"} and bias_4h != "bearish":
        bull += 1.0
        reasons_bull.append("1h/4h bias allows bullish setup")
    if bias_1h in {"bearish", "range"} and bias_4h != "bullish":
        bear += 1.0
        reasons_bear.append("1h/4h bias allows bearish setup")

    if bull >= bear and bull >= STRATEGY_MIN_SCORE:
        return StrategyVote("SMC", "BUY", bull, reasons_bull)
    if bear >= STRATEGY_MIN_SCORE:
        return StrategyVote("SMC", "SELL", bear, reasons_bear)
    return StrategyVote("SMC", "WAIT", max(bull, bear), reasons_bull + reasons_bear)


def vote_ema_trend(df_entry: pd.DataFrame, bias_1h: str, bias_4h: str) -> StrategyVote:
    last = df_entry.iloc[-1]
    reasons: List[str] = []
    if last["ema_fast"] > last["ema_slow"] and last["close"] > last["ema_fast"] and bias_1h == "bullish" and bias_4h != "bearish":
        reasons.append(f"{ENTRY_TIMEFRAME} EMA trend bullish")
        reasons.append("1h trend bullish")
        return StrategyVote("EMA trend", "BUY", 2.0, reasons)
    if last["ema_fast"] < last["ema_slow"] and last["close"] < last["ema_fast"] and bias_1h == "bearish" and bias_4h != "bullish":
        reasons.append(f"{ENTRY_TIMEFRAME} EMA trend bearish")
        reasons.append("1h trend bearish")
        return StrategyVote("EMA trend", "SELL", 2.0, reasons)
    return StrategyVote("EMA trend", "WAIT", 0.0, reasons)


def vote_breakout(df_entry: pd.DataFrame) -> StrategyVote:
    breakout = detect_breakout(df_entry)
    if breakout == "bullish":
        reasons = [f"{ENTRY_TIMEFRAME} resistance breakout"]
        if volume_confirmation(df_entry, "bullish"):
            reasons.append("volume confirms breakout")
            return StrategyVote("Breakout", "BUY", 2.0, reasons)
        return StrategyVote("Breakout", "BUY", 1.0, reasons)
    if breakout == "bearish":
        reasons = [f"{ENTRY_TIMEFRAME} support breakdown"]
        if volume_confirmation(df_entry, "bearish"):
            reasons.append("volume confirms breakdown")
            return StrategyVote("Breakout", "SELL", 2.0, reasons)
        return StrategyVote("Breakout", "SELL", 1.0, reasons)
    return StrategyVote("Breakout", "WAIT", 0.0, [])


def vote_rsi_reversal(df_entry: pd.DataFrame) -> StrategyVote:
    last = df_entry.iloc[-1]
    sr = near_sr_zone(df_entry)
    pattern = candle_patterns(df_entry)
    if last["rsi"] <= 35 and sr == "support" and pattern["direction"] != "bearish":
        return StrategyVote("RSI reversal", "BUY", 2.0, [f"{ENTRY_TIMEFRAME} RSI oversold near support"], reversal=True)
    if last["rsi"] >= 65 and sr == "resistance" and pattern["direction"] != "bullish":
        return StrategyVote("RSI reversal", "SELL", 2.0, [f"{ENTRY_TIMEFRAME} RSI overbought near resistance"], reversal=True)
    return StrategyVote("RSI reversal", "WAIT", 0.0, [], reversal=True)


def vote_macd_momentum(df_entry: pd.DataFrame) -> StrategyVote:
    last = df_entry.iloc[-1]
    prev = df_entry.iloc[-2]
    if last["macd"] > last["macd_signal"] and last["macd_hist"] > 0 and last["macd_hist"] >= prev["macd_hist"]:
        return StrategyVote("MACD momentum", "BUY", 1.5, [f"{ENTRY_TIMEFRAME} MACD momentum bullish"])
    if last["macd"] < last["macd_signal"] and last["macd_hist"] < 0 and last["macd_hist"] <= prev["macd_hist"]:
        return StrategyVote("MACD momentum", "SELL", 1.5, [f"{ENTRY_TIMEFRAME} MACD momentum bearish"])
    return StrategyVote("MACD momentum", "WAIT", 0.0, [])


def vote_sr_bounce(df_entry: pd.DataFrame) -> StrategyVote:
    sr = near_sr_zone(df_entry)
    pattern = candle_patterns(df_entry)
    if sr == "support" and pattern["direction"] == "bullish":
        return StrategyVote("Support/resistance bounce", "BUY", 1.5, [f"{ENTRY_TIMEFRAME} bullish rejection from support"], reversal=True)
    if sr == "resistance" and pattern["direction"] == "bearish":
        return StrategyVote("Support/resistance bounce", "SELL", 1.5, [f"{ENTRY_TIMEFRAME} bearish rejection from resistance"], reversal=True)
    return StrategyVote("Support/resistance bounce", "WAIT", 0.0, [], reversal=True)


def vote_volume_trend(df_entry: pd.DataFrame, bias_1h: str) -> StrategyVote:
    last = df_entry.iloc[-1]
    if last["close"] > last["ema_fast"] and bias_1h == "bullish" and volume_confirmation(df_entry, "bullish"):
        return StrategyVote("Volume trend", "BUY", 1.5, ["volume confirmation present", "volume confirms bullish trend"])
    if last["close"] < last["ema_fast"] and bias_1h == "bearish" and volume_confirmation(df_entry, "bearish"):
        return StrategyVote("Volume trend", "SELL", 1.5, ["volume confirmation present", "volume confirms bearish trend"])
    return StrategyVote("Volume trend", "WAIT", 0.0, [])


def analyze_multi_strategy(data: Dict[str, pd.DataFrame], guard: RiskGuard) -> Tuple[Signal, Dict[str, object]]:
    required = {"5m", "15m", "1h", "4h"}
    missing = required - set(data.keys())
    if missing:
        raise ValueError(f"Missing timeframes: {sorted(missing)}")

    df_entry = entry_dataframe(data)
    df_1h = data["1h"]
    df_4h = data["4h"]
    last = df_entry.iloc[-1]
    ts = pd.Timestamp(last["timestamp"])
    bias_1h = trend_bias(df_1h)
    bias_4h = trend_bias(df_4h)
    regime = market_regime(data["15m"])
    vol_state = volatility_state(last)
    adx_entry = float(last.get("adx", 0.0) or 0.0)
    atr_value = float(last.get("atr", 0.0) or 0.0)
    atr_pct = float(last.get("atr_pct", 0.0) or 0.0)

    votes = [
        vote_smc(df_entry, bias_1h, bias_4h),
        vote_ema_trend(df_entry, bias_1h, bias_4h),
        vote_breakout(df_entry),
        vote_rsi_reversal(df_entry),
        vote_macd_momentum(df_entry),
        vote_sr_bounce(df_entry),
        vote_volume_trend(df_entry, bias_1h),
    ]
    buy_votes = [v for v in votes if v.side == "BUY" and v.score >= STRATEGY_MIN_SCORE]
    sell_votes = [v for v in votes if v.side == "SELL" and v.score >= STRATEGY_MIN_SCORE]
    buy_score = sum(v.score for v in buy_votes)
    sell_score = sum(v.score for v in sell_votes)
    chosen_votes = buy_votes if buy_score >= sell_score else sell_votes
    side = "BUY" if chosen_votes is buy_votes and buy_score >= sell_score else "SELL"
    score = int(round(max(buy_score, sell_score)))
    strategy_names = [v.name for v in chosen_votes]
    reasons = [reason for vote in chosen_votes for reason in vote.reasons]
    rejected: List[str] = []

    if len(chosen_votes) < MULTI_MIN_CONFIRMATIONS or max(buy_score, sell_score) < MULTI_MIN_SCORE:
        rejected.append("not_enough_strategy_confirmation")
        side = "WAIT"
    if buy_score == sell_score:
        rejected.append("strategy_votes_conflict")
        side = "WAIT"
    if regime == "chop" and not any(v.reversal for v in chosen_votes):
        rejected.append("chop_market_without_reversal_strategy")
    if atr_pct < SCALP_MIN_ATR_PCT:
        rejected.append("volatility_too_low")
    if atr_pct > SCALP_MAX_ATR_PCT:
        rejected.append("volatility_spike_too_high")
    if adx_entry < ADX_MIN_TREND and not any(v.reversal for v in chosen_votes):
        rejected.append("weak_trend_adx_filter")
    if news_risk_active(ts):
        rejected.append("high_impact_news_window")
    if guard.trading_paused():
        rejected.append("risk_guard_pause_active")
    current_drawdown = safe_div(guard.start_equity - guard.equity, guard.start_equity)
    if current_drawdown > MAX_DRAWDOWN_PCT * 0.85:
        rejected.append("equity_protection_active")

    feature_snapshot = build_smc_feature_snapshot(data)
    ml_features: Dict[str, float] = {}
    ml_prediction: Dict[str, Any] = {"enabled": False, "decision": "passive"}
    entry = round(float(last["close"]), 2)

    if side in {"BUY", "SELL"}:
        sl, tp1, tp2, risk_pct, pos_size, trailing_dist = build_trade_levels(
            side=side,
            df_5m=df_entry,
            entry=entry,
            current_atr=atr_value,
            score=score,
            regime=regime,
            vol_state=vol_state,
            adx_value=adx_entry,
            equity=guard.equity,
        )
        stop_reject = validate_stop_distance(entry, sl, atr_value)
        if stop_reject:
            rejected.append(stop_reject)
            side = "WAIT"
    else:
        sl = tp1 = tp2 = trailing_dist = None
        risk_pct = 0.0
        pos_size = 0.0

    if side in {"BUY", "SELL"}:
        ml_features = build_ml_features(feature_snapshot, side, int(round(buy_score)), int(round(sell_score)))
        ml_prediction = ml_filter.predict(ml_features)
        if ml_prediction.get("decision") == "skip":
            rejected.append("ml_filter_skip")
            side = "WAIT"

    context = {
        "timestamp": ts,
        "current_price": entry,
        "regime": regime,
        "volatility_state": vol_state,
        "bull_score": round(buy_score, 2),
        "bear_score": round(sell_score, 2),
        "strategy_name": "Multi-strategy confirmation",
        "strategy_votes": [to_plain_value(v.__dict__) for v in votes],
        "timeframe": ENTRY_TIMEFRAME,
        "rr": reward_risk_label(),
        "features": {**feature_snapshot, **ml_features, "strategy_count": float(len(chosen_votes)), "timeframe_code": 15.0 if ENTRY_TIMEFRAME == "15m" else 5.0},
        "ml_prediction": ml_prediction,
    }

    if rejected or side == "WAIT":
        return Signal(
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
            reason=" | ".join(reasons) if reasons else "No valid multi-strategy alignment",
            rejected_reason=" | ".join(rejected),
            strategy_name="Multi-strategy confirmation",
            timeframe=ENTRY_TIMEFRAME,
            rr=reward_risk_label(),
            ml_win_probability=ml_prediction.get("win_probability"),
            ml_expected_r=ml_prediction.get("expected_r"),
        ), context

    if ml_prediction.get("enabled"):
        reasons.append("ML filter passed")

    return Signal(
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
        strategy_name="Multi-strategy confirmation",
        timeframe=ENTRY_TIMEFRAME,
        rr=reward_risk_label(),
        ml_win_probability=ml_prediction.get("win_probability"),
        ml_expected_r=ml_prediction.get("expected_r"),
    ), context


def analyze_market(data: Dict[str, pd.DataFrame], guard: RiskGuard) -> Tuple[Signal, Dict[str, object]]:
    if STRATEGY_MODE == "multi":
        return analyze_multi_strategy(data, guard)
    if STRATEGY_MODE == "smc_scalp":
        return analyze_smc_scalp(data, guard)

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

    if regime == "chop" and breakout_15m != "none" and not consolidation_before_breakout(df_15m):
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
        "current_price": round(float(last_5m["close"]), 2),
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

    def maybe_open(self, signal: Signal, ts: pd.Timestamp, features: Optional[Dict[str, Any]] = None) -> bool:
        if signal.action not in {"BUY", "SELL"} or self.open_trade is not None:
            return False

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
            "features": features or {},
            "strategy_name": signal.strategy_name,
            "timeframe": signal.timeframe,
            "rr": signal.rr,
        }
        return True

    def open_position_summary(self, current_price: Optional[float] = None) -> Optional[Dict[str, Any]]:
        if self.open_trade is None:
            return None
        t = self.open_trade
        side = t["side"]
        entry = float(t["entry"])
        sign = map_side_to_sign(side)
        unrealized_r = None
        if current_price is not None:
            risk_distance = max(float(t["risk_distance"]), 1e-9)
            unrealized_r = round(((float(current_price) - entry) * sign) / risk_distance, 4)
        return {
            "state": "HOLD",
            "side": side,
            "strategy_name": t.get("strategy_name"),
            "timeframe": t.get("timeframe"),
            "entry_time": t["entry_time"],
            "entry": entry,
            "stop_loss": t["sl"],
            "tp1": t["tp1"],
            "tp2": t["tp2"],
            "rr": t.get("rr"),
            "tp1_hit": t["tp1_hit"],
            "unrealized_r": unrealized_r,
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
        bars_held = 0
        max_favorable = entry

        for bar_index, (_, row) in enumerate(candles.iloc[1:].iterrows(), start=1):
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
                    bars_held = bar_index
                    break
                if high >= tp2:
                    exit_price = tp2
                    exit_time = row["timestamp"]
                    exit_reason = "tp2_hit"
                    bars_held = bar_index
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
                    bars_held = bar_index
                    break
                if low <= tp2:
                    exit_price = tp2
                    exit_time = row["timestamp"]
                    exit_reason = "tp2_hit"
                    bars_held = bar_index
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
            bars_held=bars_held,
            pnl=round(pnl, 4),
            pnl_pct=round(safe_div(pnl, self.guard.equity), 6),
            r_multiple=round(safe_div(pnl, risk_amt), 4),
            result="WIN" if pnl > 0 else "LOSS",
            reason=exit_reason,
            features=t.get("features", {}),
            strategy_name=str(t.get("strategy_name") or ""),
            timeframe=str(t.get("timeframe") or ""),
            rr=str(t.get("rr") or ""),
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
            "net_pnl": 0.0,
            "avg_r": 0.0,
            "profit_factor": 0.0,
            "max_drawdown_pct": 0.0,
            "long_win_rate": 0.0,
            "short_win_rate": 0.0,
            "avg_duration_bars": 0.0,
            "strategy_performance": {},
            "timeframe_performance": {},
        }

    pnls = [t.pnl for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]

    equity = start_equity
    peak = start_equity
    max_dd = 0.0
    for p in pnls:
        equity += p
        peak = max(peak, equity)
        dd = safe_div((peak - equity), peak)
        max_dd = max(max_dd, dd)

    def group_performance(key_fn) -> Dict[str, Dict[str, float]]:
        out: Dict[str, Dict[str, float]] = {}
        keys = sorted({key_fn(t) or "unknown" for t in trades})
        for key in keys:
            subset = [t for t in trades if (key_fn(t) or "unknown") == key]
            subset_wins = [t for t in subset if t.pnl > 0]
            out[str(key)] = {
                "trades": len(subset),
                "win_rate": round(safe_div(len(subset_wins), len(subset)), 4),
                "net_pnl": round(sum(t.pnl for t in subset), 4),
                "avg_r": round(statistics.mean([t.r_multiple for t in subset]), 4) if subset else 0.0,
            }
        return out

    longs = [t for t in trades if t.side == "BUY"]
    shorts = [t for t in trades if t.side == "SELL"]

    return {
        "trades": len(trades),
        "win_rate": round(len(wins) / len(trades), 4),
        "net_pnl": round(sum(pnls), 4),
        "avg_r": round(statistics.mean([t.r_multiple for t in trades]), 4),
        "profit_factor": round(safe_div(sum(wins), abs(sum(losses)) if losses else 0.0), 4),
        "max_drawdown_pct": round(max_dd, 4),
        "long_win_rate": round(safe_div(len([t for t in longs if t.pnl > 0]), len(longs)), 4),
        "short_win_rate": round(safe_div(len([t for t in shorts if t.pnl > 0]), len(shorts)), 4),
        "avg_duration_bars": round(statistics.mean([t.bars_held for t in trades]), 2),
        "strategy_performance": group_performance(lambda t: t.strategy_name),
        "timeframe_performance": group_performance(lambda t: t.timeframe),
    }


def run_backtest(symbol: str, limit: int = BACKTEST_LIMIT) -> None:
    print(f"Running backtest for {symbol} with {limit} candles...")
    backtest_entry_tf = "5m" if STRATEGY_MODE == "smc_scalp" else ENTRY_TIMEFRAME
    print(f"Backtest entry timeframe: {backtest_entry_tf}")

    df_5m = fetch_ohlcv(symbol, "5m", limit=limit)
    data_all = {
        "5m": df_5m,
        "15m": resample_ohlcv(df_5m, "15min"),
        "1h": resample_ohlcv(df_5m, "1h"),
        "4h": resample_ohlcv(df_5m, "4h"),
    }
    df_entry_all = data_all.get(backtest_entry_tf, df_5m)

    guard = RiskGuard()
    stats = StrategyStats()
    tracker = PaperTradeTracker(guard)
    trades: List[TradeResult] = []

    for i in range(80, len(df_entry_all)):
        ts = df_entry_all.iloc[i]["timestamp"]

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
        if signal.action in {"BUY", "SELL"} and tracker.open_trade is None and i + 1 < len(df_entry_all):
            next_entry_row = df_entry_all.iloc[i + 1]
            next_open = float(next_entry_row["open"])
            row = df_entry_all.iloc[i]
            atr_pct_now = float(row.get("atr_pct", 0.8) or 0.8)
            vol_ma_now = float(row.get("vol_ma20", 0.0) or 0.0)
            regime_hint = "trend" if float(row.get("adx", 0.0) or 0.0) >= 25 else "chop"
            slip_rate = estimate_slippage_rate(atr_pct_now, signal.position_size, vol_ma_now, regime_hint)
            slip = next_open * slip_rate
            entry = next_open + slip if signal.action == "BUY" else next_open - slip
            entry = round(entry, 2)
            if STRATEGY_MODE == "smc_scalp":
                sl, tp1, tp2, risk_pct, pos_size, trailing_dist = smc_scalp_levels(
                    side=signal.action,
                    df_5m=sliced["5m"],
                    entry=entry,
                    current_atr=float(row.get("atr", 0.0) or 0.0),
                    score=signal.score,
                    equity=guard.equity,
                )
            else:
                sl, tp1, tp2, risk_pct, pos_size, trailing_dist = build_trade_levels(
                    side=signal.action,
                    df_5m=sliced[ENTRY_TIMEFRAME],
                    entry=entry,
                    current_atr=float(row.get("atr", 0.0) or 0.0),
                    score=signal.score,
                    regime=str(context.get("regime") or "chop"),
                    vol_state=str(context.get("volatility_state") or "normal"),
                    adx_value=float(sliced["15m"].iloc[-1].get("adx", 0.0) or 0.0),
                    equity=guard.equity,
                )

            shifted_signal = Signal(
                action=signal.action,
                confidence=signal.confidence,
                score=signal.score,
                entry=entry,
                stop_loss=sl,
                tp1=tp1,
                tp2=tp2,
                risk_pct=risk_pct,
                position_size=pos_size,
                trailing_distance=trailing_dist,
                reason=signal.reason,
                rejected_reason=signal.rejected_reason,
                strategy_name=signal.strategy_name,
                timeframe=signal.timeframe,
                rr=signal.rr,
                ml_win_probability=signal.ml_win_probability,
                ml_expected_r=signal.ml_expected_r,
            )
            tracker.maybe_open(shifted_signal, next_entry_row["timestamp"], context.get("features", {}))

        closed = tracker.update(df_5m[df_5m["timestamp"] <= ts])
        if closed:
            trades.append(closed)
            log_trade(closed, path=BACKTEST_LOG_PATH)
            stats.update(closed, str(context.get("regime", "chop")))

    metrics = compute_backtest_metrics(trades, ACCOUNT_EQUITY)
    print("Backtest metrics:")
    for k, v in metrics.items():
        print(f"  {k}: {v}")
    print(f"Win rate by regime: {stats.summary()}")


# ============================================================
# OUTPUT
# ============================================================
def print_signal(signal: Signal, context: Dict[str, object]) -> None:
    open_position = context.get("open_position") or {}
    ml_prediction = context.get("ml_prediction") if isinstance(context.get("ml_prediction"), dict) else {}
    win_prob = signal.ml_win_probability if signal.ml_win_probability is not None else ml_prediction.get("win_probability")
    expected_r = signal.ml_expected_r if signal.ml_expected_r is not None else ml_prediction.get("expected_r")
    print("\n" + "=" * 72)
    print(f"ACTION       : {signal.action}")
    print(f"SYMBOL       : {SYMBOL} Perpetual")
    print(f"TIMEFRAME    : {signal.timeframe or context.get('timeframe') or ENTRY_TIMEFRAME}")
    print(f"STRATEGY     : {signal.strategy_name or context.get('strategy_name') or STRATEGY_MODE}")
    print(f"CURRENT PRICE: {context.get('current_price')}")
    print(f"ENTRY        : {signal.entry}")
    print(f"STOP LOSS    : {signal.stop_loss}")
    print(f"TP1          : {signal.tp1}")
    print(f"TP2          : {signal.tp2}")
    print(f"RISK REWARD  : {signal.rr or context.get('rr') or reward_risk_label()}")
    print(f"CONFIDENCE   : {signal.confidence} (score {signal.score})")
    print(f"WIN PROB     : {round(win_prob * 100, 1) if win_prob is not None else 'n/a'}")
    print(f"EXPECTED R   : {round(expected_r, 3) if expected_r is not None else 'n/a'}")
    print(f"RISK %       : {round(signal.risk_pct * 100, 2)}")
    print(f"POSITION SIZE: {round(signal.position_size, 6)}")
    print(f"TRAIL DIST   : {signal.trailing_distance}")
    print(f"REGIME       : {context.get('regime')} | VOL: {context.get('volatility_state')}")
    print(f"BULL/BEAR    : {context.get('bull_score')} / {context.get('bear_score')}")
    print("REASON:")
    for item in [part.strip() for part in signal.reason.split("|") if part.strip()]:
        print(f"- {item}")
    if signal.rejected_reason:
        print(f"FILTERED     : {signal.rejected_reason}")
    if isinstance(open_position, dict) and open_position:
        print(
            "OPEN POSITION: "
            f"{open_position.get('state')} {open_position.get('side')} "
            f"entry={open_position.get('entry')} "
            f"sl={open_position.get('stop_loss')} "
            f"tp1={open_position.get('tp1')} "
            f"tp2={open_position.get('tp2')} "
            f"unrealized_r={open_position.get('unrealized_r')}"
        )
    print("=" * 72)


def enrich_live_context_price(context: Dict[str, object]) -> None:
    fallback = context.get("current_price")
    fallback_price = float(fallback) if fallback is not None else None
    live_snapshot = binance_market_stream.get_snapshot() if not RUN_BACKTEST else {}
    context["candle_close_price"] = fallback_price
    context["live_market"] = live_snapshot
    current_price = resolve_current_price(fallback_price)
    context["current_price_source"] = (
        REALTIME_PRICE_SOURCE if current_price is not None and current_price != fallback_price else "candle"
    )
    context["current_price"] = current_price


def attach_open_position_context(context: Dict[str, object], tracker: PaperTradeTracker) -> None:
    current_price = context.get("current_price")
    price = float(current_price) if current_price is not None else None
    context["open_position"] = tracker.open_position_summary(price)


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

    closed_now = pd.Timestamp("2026-01-01T00:10:00Z")
    raw_candles = pd.DataFrame(
        [
            [pd.Timestamp("2026-01-01T00:00:00Z"), 100, 101, 99, 100.5, 10],
            [pd.Timestamp("2026-01-01T00:05:00Z"), 100.5, 101, 100, 100.8, 12],
            [pd.Timestamp("2026-01-01T00:10:00Z"), 100.8, 102, 100, 101.5, 14],
        ],
        columns=["timestamp", "open", "high", "low", "close", "volume"],
    )
    assert len(drop_incomplete_candles(raw_candles, "5m", now=closed_now)) == 2

    resampled = resample_ohlcv(up.head(240), "15min")
    assert resampled.iloc[0]["timestamp"] == up.iloc[0]["timestamp"] + pd.Timedelta(minutes=15)

    smc_rows = []
    smc_ts = pd.date_range("2026-02-01", periods=80, freq="5min", tz="UTC")
    price = 100.0
    for i in range(80):
        price += 0.03
        o = price
        c = price + 0.02
        h = c + 0.08
        l = o - 0.08
        smc_rows.append([smc_ts[i], o, h, l, c, 1000 + i])
    prior_low = min(row[3] for row in smc_rows[-13:-1])
    smc_rows[-2] = [smc_ts[-2], price, price + 0.10, prior_low - 0.25, prior_low + 0.18, 1400]
    prior_high = max(row[2] for row in smc_rows[-12:-1])
    smc_rows[-1] = [smc_ts[-1], prior_high - 0.05, prior_high + 0.45, prior_high - 0.12, prior_high + 0.32, 1800]
    smc_df = add_indicators(pd.DataFrame(smc_rows, columns=["timestamp", "open", "high", "low", "close", "volume"]))
    assert recent_liquidity_sweep(smc_df, "bullish")
    assert market_structure_shift(smc_df) == "bullish"
    sl, tp1, tp2, risk_pct, size, trail = smc_scalp_levels("BUY", smc_df, float(smc_df.iloc[-1]["close"]), 0.5, 8, 10000)
    assert sl < float(smc_df.iloc[-1]["close"]) < tp1 < tp2
    assert risk_pct > 0 and size > 0 and trail > 0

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
    print(f"Strategy mode: {STRATEGY_MODE}")
    print(f"Entry timeframe: {ENTRY_TIMEFRAME}")
    print(f"Update interval: {POLL_SECONDS}s")
    print(f"Run type/id: {RUN_TYPE} / {RUN_ID}")
    print(f"MongoDB: {'configured' if mongo_store.configured else 'not configured'} db={MONGO_DB_NAME}")
    print(f"Realtime price source: {REALTIME_PRICE_SOURCE}")

    send_telegram(f"Bot started. Pair={SYMBOL} Paper={PAPER_MODE}")

    if RUN_BACKTEST:
        run_backtest(SYMBOL)
        return

    if REALTIME_PRICE_SOURCE == "binance_ws":
        binance_market_stream.start()

    guard = RiskGuard()
    stats = StrategyStats()
    tracker = PaperTradeTracker(guard)
    last_action = None
    last_entry_timestamp: Optional[pd.Timestamp] = None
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
            enrich_live_context_price(context)

            closed = tracker.update(data["5m"])
            if closed:
                log_trade(closed)
                regime_now = str(context.get("regime", "chop"))
                stats.update(closed, regime_now)
                print(f"[Paper Trade Closed] {closed.result} pnl={closed.pnl} r={closed.r_multiple}")
                print(f"[Stats] {stats.summary()}")
                send_telegram(
                    f"Paper trade closed: {closed.result} pnl={closed.pnl} r={closed.r_multiple}\n"
                    f"Stats: {stats.summary()}"
                )

            signal_ts = pd.Timestamp(context.get("timestamp", data["5m"].iloc[-1]["timestamp"]))
            is_new_entry_candle = last_entry_timestamp is None or signal_ts > last_entry_timestamp
            if signal.action in {"BUY", "SELL"} and is_new_entry_candle:
                opened = tracker.maybe_open(signal, signal_ts, context.get("features", {}))
                if opened:
                    execute_trade(signal)
                    last_entry_timestamp = signal_ts
                else:
                    print("[Signal Skipped] Paper trade already open")
            elif signal.action in {"BUY", "SELL"}:
                print(f"[Signal Skipped] Already processed entry candle {signal_ts}")

            attach_open_position_context(context, tracker)
            print_signal(signal, context)
            log_signal(signal, context)

            if signal.action in {"BUY", "SELL"} or last_action != "WAIT":
                send_telegram(
                    format_signal_message(
                        signal,
                        SYMBOL,
                        context.get("current_price"),
                        context.get("open_position") if isinstance(context.get("open_position"), dict) else None,
                    )
                )

            last_action = signal.action

        except Exception as exc:
            msg = f"[Bot Error] {exc}"
            print(msg)
            send_telegram(msg)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    run_tests()
    main()
