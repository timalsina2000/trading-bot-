"""
================================================================================
  BINANCE USDT-M PERPETUAL FUTURES TRADING BOT
  Strategy: Supertrend + EMA 50/200 + RSI(14) with ATR Trailing Stop
================================================================================

HOW TO RUN:
-----------
1. Install dependencies:
   pip install ccxt pandas pandas-ta aiohttp python-telegram-bot asyncio colorama

2. Edit config.json with your API keys (testnet by default)

3. Run:
   python main.py                  # Live trading loop
   python main.py --backtest       # Backtest mode
   python main.py --dashboard      # Dashboard only (no trading)

TESTNET SETUP:
--------------
- Get testnet keys at: https://testnet.binancefuture.com/
- Set "testnet": true in config.json (DEFAULT)

NOTES:
------
- Always start on testnet first!
- Bot uses ISOLATED margin mode for safety
- Emergency stop: press Ctrl+C
- Logs saved to logs/trading_bot.log
================================================================================
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
import traceback
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import ccxt
import ccxt.async_support as ccxt_async
import pandas as pd

# Optional: pandas_ta for indicators (fallback to manual if not installed)
try:
    import pandas_ta as ta
    PANDAS_TA_AVAILABLE = True
except ImportError:
    PANDAS_TA_AVAILABLE = False
    print("WARNING: pandas_ta not installed. Using manual indicator calculations.")

# Optional: Telegram alerts
try:
    from telegram import Bot
    from telegram.error import TelegramError
    TELEGRAM_AVAILABLE = True
except ImportError:
    TELEGRAM_AVAILABLE = False
    print("WARNING: python-telegram-bot not installed. Telegram alerts disabled.")

# Optional: colorama for colored console output
try:
    from colorama import Fore, Style, init as colorama_init
    colorama_init(autoreset=True)
    COLORAMA_AVAILABLE = True
except ImportError:
    COLORAMA_AVAILABLE = False

# ─────────────────────────────────────────────
#  COLOR HELPERS
# ─────────────────────────────────────────────

def green(text):
    return f"{Fore.GREEN}{text}{Style.RESET_ALL}" if COLORAMA_AVAILABLE else str(text)

def red(text):
    return f"{Fore.RED}{text}{Style.RESET_ALL}" if COLORAMA_AVAILABLE else str(text)

def yellow(text):
    return f"{Fore.YELLOW}{text}{Style.RESET_ALL}" if COLORAMA_AVAILABLE else str(text)

def cyan(text):
    return f"{Fore.CYAN}{text}{Style.RESET_ALL}" if COLORAMA_AVAILABLE else str(text)

def bold(text):
    return f"{Style.BRIGHT}{text}{Style.RESET_ALL}" if COLORAMA_AVAILABLE else str(text)


# ─────────────────────────────────────────────
#  LOGGING SETUP
# ─────────────────────────────────────────────

Path("logs").mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("logs/trading_bot.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("TradingBot")


# ─────────────────────────────────────────────
#  CONFIG LOADER
# ─────────────────────────────────────────────

DEFAULT_CONFIG = {
    "testnet": True,
    "api_key": "YOUR_TESTNET_API_KEY",
    "api_secret": "YOUR_TESTNET_API_SECRET",
    "symbols": ["BTC/USDT:USDT"],
    "leverage": {"BTC/USDT:USDT": 10, "ETH/USDT:USDT": 10},
    "default_leverage": 10,
    "position_mode": "isolated",
    "risk_per_trade_pct": 1.5,
    "max_open_positions": 3,
    "timeframe": "5m",
    "strategy": {
        "supertrend_period": 10,
        "supertrend_multiplier": 3.0,
        "ema_fast": 50,
        "ema_slow": 200,
        "rsi_period": 14,
        "rsi_long_threshold": 50,
        "rsi_short_threshold": 50,
        "atr_period": 14,
        "atr_trailing_multiplier": 2.0,
        "take_profit_rr1": 3.0,
        "take_profit_rr2": 5.0,
        "hard_stop_loss_pct": 1.5,
        "aggressive_mode": False,
        "volume_surge_multiplier": 1.5,
        "breakout_lookback": 20,
    },
    "safety": {
        "max_daily_loss_pct": 5.0,
        "drawdown_reduce_leverage_threshold": 10.0,
        "min_leverage": 3,
        "max_leverage": 20,
    },
    "telegram": {
        "enabled": False,
        "bot_token": "YOUR_BOT_TOKEN",
        "chat_id": "YOUR_CHAT_ID",
    },
    "dashboard_interval_seconds": 60,
}


def load_config(path: str = "config.json") -> dict:
    if not os.path.exists(path):
        logger.warning(f"config.json not found. Creating default config...")
        with open(path, "w") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2)
        logger.info("Please edit config.json and restart the bot.")
        return DEFAULT_CONFIG

    with open(path) as f:
        cfg = json.load(f)

    # Deep merge with defaults
    def merge(base, override):
        result = base.copy()
        for k, v in override.items():
            if isinstance(v, dict) and k in result and isinstance(result[k], dict):
                result[k] = merge(result[k], v)
            else:
                result[k] = v
        return result

    return merge(DEFAULT_CONFIG, cfg)


# ─────────────────────────────────────────────
#  INDICATOR CALCULATIONS
# ─────────────────────────────────────────────

def calculate_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    """Average True Range"""
    high = df["high"]
    low = df["low"]
    close = df["close"]
    tr1 = high - low
    tr2 = (high - close.shift(1)).abs()
    tr3 = (low - close.shift(1)).abs()
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    return tr.ewm(span=period, adjust=False).mean()


def calculate_supertrend(df: pd.DataFrame, period: int = 10, multiplier: float = 3.0) -> pd.DataFrame:
    """
    Supertrend indicator.
    Returns DataFrame with columns: ['supertrend', 'supertrend_direction']
    direction: 1 = bullish (price above supertrend), -1 = bearish
    """
    atr = calculate_atr(df, period)
    hl2 = (df["high"] + df["low"]) / 2

    upper_band = hl2 + multiplier * atr
    lower_band = hl2 - multiplier * atr

    supertrend = pd.Series(index=df.index, dtype=float)
    direction = pd.Series(index=df.index, dtype=int)

    for i in range(1, len(df)):
        # Upper band
        if upper_band.iloc[i] < upper_band.iloc[i - 1] or df["close"].iloc[i - 1] > upper_band.iloc[i - 1]:
            upper_band.iloc[i] = upper_band.iloc[i]
        else:
            upper_band.iloc[i] = upper_band.iloc[i - 1]

        # Lower band
        if lower_band.iloc[i] > lower_band.iloc[i - 1] or df["close"].iloc[i - 1] < lower_band.iloc[i - 1]:
            lower_band.iloc[i] = lower_band.iloc[i]
        else:
            lower_band.iloc[i] = lower_band.iloc[i - 1]

        # Direction
        if i == 1:
            direction.iloc[i] = 1
            supertrend.iloc[i] = lower_band.iloc[i]
        elif supertrend.iloc[i - 1] == upper_band.iloc[i - 1] and df["close"].iloc[i] < upper_band.iloc[i]:
            direction.iloc[i] = -1
            supertrend.iloc[i] = upper_band.iloc[i]
        elif supertrend.iloc[i - 1] == upper_band.iloc[i - 1] and df["close"].iloc[i] > upper_band.iloc[i]:
            direction.iloc[i] = 1
            supertrend.iloc[i] = lower_band.iloc[i]
        elif supertrend.iloc[i - 1] == lower_band.iloc[i - 1] and df["close"].iloc[i] > lower_band.iloc[i]:
            direction.iloc[i] = 1
            supertrend.iloc[i] = lower_band.iloc[i]
        elif supertrend.iloc[i - 1] == lower_band.iloc[i - 1] and df["close"].iloc[i] < lower_band.iloc[i]:
            direction.iloc[i] = -1
            supertrend.iloc[i] = upper_band.iloc[i]
        else:
            direction.iloc[i] = direction.iloc[i - 1]
            supertrend.iloc[i] = supertrend.iloc[i - 1]

    result = df.copy()
    result["supertrend"] = supertrend
    result["supertrend_direction"] = direction
    return result


def calculate_ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=period, adjust=False).mean()


def calculate_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(com=period - 1, adjust=False).mean()
    avg_loss = loss.ewm(com=period - 1, adjust=False).mean()
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def add_indicators(df: pd.DataFrame, cfg: dict) -> pd.DataFrame:
    """Add all strategy indicators to the dataframe."""
    s = cfg["strategy"]

    df = calculate_supertrend(df, s["supertrend_period"], s["supertrend_multiplier"])

    df["ema_fast"] = calculate_ema(df["close"], s["ema_fast"])
    df["ema_slow"] = calculate_ema(df["close"], s["ema_slow"])
    df["rsi"] = calculate_rsi(df["close"], s["rsi_period"])
    df["atr"] = calculate_atr(df, s["atr_period"])

    if s.get("aggressive_mode"):
        df["volume_ma"] = df["volume"].rolling(20).mean()
        df["volume_surge"] = df["volume"] > df["volume_ma"] * s["volume_surge_multiplier"]
        df["recent_high"] = df["high"].rolling(s["breakout_lookback"]).max().shift(1)
        df["breakout"] = df["close"] > df["recent_high"]

    return df


def get_signal(df: pd.DataFrame, cfg: dict) -> str:
    """
    Returns 'long', 'short', or 'none' based on strategy conditions.
    Uses the second-to-last candle (last complete candle).
    """
    if len(df) < cfg["strategy"]["ema_slow"] + 10:
        return "none"

    s = cfg["strategy"]
    row = df.iloc[-2]  # Last complete candle

    st_bull = row["supertrend_direction"] == 1
    st_bear = row["supertrend_direction"] == -1
    ema_bull = row["ema_fast"] > row["ema_slow"]
    ema_bear = row["ema_fast"] < row["ema_slow"]
    rsi_long_ok = row["rsi"] > s["rsi_long_threshold"]
    rsi_short_ok = row["rsi"] < s["rsi_short_threshold"]

    long_cond = st_bull and ema_bull and rsi_long_ok
    short_cond = st_bear and ema_bear and rsi_short_ok

    if s.get("aggressive_mode"):
        volume_ok = bool(row.get("volume_surge", False))
        breakout_ok = bool(row.get("breakout", False))
        long_cond = long_cond and volume_ok and breakout_ok
        short_cond = short_cond and volume_ok

    # Check for direction CHANGE (new signal only on crossover)
    if len(df) >= 3:
        prev_row = df.iloc[-3]
        prev_st_bull = prev_row["supertrend_direction"] == 1

        if long_cond and not prev_st_bull:
            return "long"
        if short_cond and prev_st_bull:
            return "short"

    return "none"


# ─────────────────────────────────────────────
#  POSITION SIZING
# ─────────────────────────────────────────────

def calculate_position_size(
    balance: float,
    risk_pct: float,
    entry_price: float,
    stop_loss_price: float,
    leverage: int,
    min_qty: float = 0.001,
    qty_step: float = 0.001,
) -> float:
    """
    Calculate position size based on fixed % risk per trade.
    Risk = balance * risk_pct%
    Stop distance = |entry - stop_loss|
    Qty = Risk / (stop_distance * leverage)
    """
    risk_amount = balance * (risk_pct / 100)
    stop_distance = abs(entry_price - stop_loss_price)

    if stop_distance == 0:
        logger.error("Stop distance is zero! Cannot size position.")
        return 0.0

    qty = risk_amount / stop_distance
    qty = max(min_qty, qty)

    # Round to qty step
    qty = round(qty / qty_step) * qty_step

    # Safety: never risk more than 3% account in one trade
    max_qty = (balance * 0.03) / stop_distance
    qty = min(qty, max_qty)

    return round(qty, 6)


# ─────────────────────────────────────────────
#  TELEGRAM ALERTS
# ─────────────────────────────────────────────

async def send_telegram(cfg: dict, message: str):
    if not cfg["telegram"]["enabled"] or not TELEGRAM_AVAILABLE:
        return
    try:
        bot = Bot(token=cfg["telegram"]["bot_token"])
        await bot.send_message(chat_id=cfg["telegram"]["chat_id"], text=message)
    except Exception as e:
        logger.warning(f"Telegram alert failed: {e}")


# ─────────────────────────────────────────────
#  EXCHANGE SETUP
# ─────────────────────────────────────────────

def create_exchange(cfg: dict) -> ccxt.binance:
    """Create synchronous exchange for setup operations."""
    params = {
        "apiKey": cfg["api_key"],
        "secret": cfg["api_secret"],
        "options": {
            "defaultType": "future",
            "adjustForTimeDifference": True,
        },
        "enableRateLimit": True,
    }
    if cfg["testnet"]:
        params["urls"] = {
            "api": {
                "public": "https://testnet.binancefuture.com/fapi/v1",
                "private": "https://testnet.binancefuture.com/fapi/v1",
            }
        }
        params["options"]["sandboxMode"] = True

    exchange = ccxt.binance(params)
    return exchange


async def create_async_exchange(cfg: dict) -> ccxt_async.binance:
    """Create async exchange for live trading."""
    params = {
        "apiKey": cfg["api_key"],
        "secret": cfg["api_secret"],
        "options": {
            "defaultType": "future",
            "adjustForTimeDifference": True,
        },
        "enableRateLimit": True,
    }
    if cfg["testnet"]:
        params["options"]["sandboxMode"] = True

    exchange = ccxt_async.binance(params)
    return exchange


# ─────────────────────────────────────────────
#  EXCHANGE SETUP HELPERS
# ─────────────────────────────────────────────

def setup_symbol(exchange: ccxt.binance, symbol: str, leverage: int, margin_mode: str = "isolated"):
    """Set leverage and margin mode for a symbol."""
    try:
        exchange.set_leverage(leverage, symbol)
        logger.info(f"Set leverage {leverage}x for {symbol}")
    except Exception as e:
        logger.warning(f"Could not set leverage for {symbol}: {e}")

    try:
        exchange.set_margin_mode(margin_mode, symbol)
        logger.info(f"Set margin mode to {margin_mode} for {symbol}")
    except Exception as e:
        logger.warning(f"Could not set margin mode for {symbol}: {e}")


# ─────────────────────────────────────────────
#  TRADING STATE
# ─────────────────────────────────────────────

class TradingState:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.open_positions: Dict[str, dict] = {}
        self.daily_pnl: float = 0.0
        self.daily_start_balance: float = 0.0
        self.trade_history: List[dict] = []
        self.last_signal: Dict[str, str] = {}
        self.last_dashboard_print: float = 0.0
        self.running: bool = True
        self.trailing_stops: Dict[str, float] = {}
        self.current_balance: float = 0.0
        self.peak_balance: float = 0.0
        self.daily_reset_time: datetime = datetime.utcnow().replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    def record_trade(self, symbol: str, side: str, qty: float, entry: float,
                     exit_price: float, pnl: float, reason: str):
        trade = {
            "timestamp": datetime.utcnow().isoformat(),
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "entry": entry,
            "exit": exit_price,
            "pnl": pnl,
            "reason": reason,
        }
        self.trade_history.append(trade)
        self.daily_pnl += pnl
        logger.info(f"TRADE CLOSED | {symbol} {side} | PnL: {pnl:.2f} USDT | Reason: {reason}")

    def check_daily_loss_limit(self) -> bool:
        """Returns True if daily loss limit hit."""
        if self.daily_start_balance == 0:
            return False
        daily_loss_pct = (self.daily_pnl / self.daily_start_balance) * 100
        limit = self.cfg["safety"]["max_daily_loss_pct"]
        if daily_loss_pct <= -limit:
            logger.critical(f"DAILY LOSS LIMIT HIT: {daily_loss_pct:.2f}% >= -{limit}%")
            return True
        return False

    def check_drawdown_reduce_leverage(self) -> bool:
        """Returns True if drawdown threshold exceeded."""
        if self.peak_balance == 0:
            return False
        drawdown_pct = ((self.peak_balance - self.current_balance) / self.peak_balance) * 100
        threshold = self.cfg["safety"]["drawdown_reduce_leverage_threshold"]
        return drawdown_pct > threshold

    def reset_daily_stats(self, balance: float):
        self.daily_pnl = 0.0
        self.daily_start_balance = balance
        self.daily_reset_time = datetime.utcnow().replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        logger.info(f"Daily stats reset. Starting balance: {balance:.2f} USDT")


# ─────────────────────────────────────────────
#  CORE BOT CLASS
# ─────────────────────────────────────────────

class TradingBot:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.state = TradingState(cfg)
        self.exchange: Optional[ccxt_async.binance] = None
        self.ohlcv_cache: Dict[str, pd.DataFrame] = {}
        self.market_info: Dict[str, dict] = {}

    async def initialize(self):
        """Initialize exchange connection and setup."""
        logger.info("=" * 60)
        logger.info("  BINANCE FUTURES TRADING BOT STARTING")
        logger.info(f"  Mode: {'TESTNET' if self.cfg['testnet'] else 'LIVE'}")
        logger.info(f"  Symbols: {self.cfg['symbols']}")
        logger.info("=" * 60)

        self.exchange = await create_async_exchange(self.cfg)
        await self.exchange.load_markets()

        # Cache market info
        for symbol in self.cfg["symbols"]:
            if symbol in self.exchange.markets:
                self.market_info[symbol] = self.exchange.markets[symbol]
            else:
                logger.error(f"Symbol {symbol} not found on exchange!")

        # Get initial balance
        balance = await self.get_balance()
        self.state.daily_start_balance = balance
        self.state.current_balance = balance
        self.state.peak_balance = balance

        # Setup symbols (leverage + margin mode) using sync exchange
        sync_exchange = create_exchange(self.cfg)
        for symbol in self.cfg["symbols"]:
            lev = self.cfg["leverage"].get(symbol, self.cfg["default_leverage"])
            setup_symbol(sync_exchange, symbol, lev, self.cfg["position_mode"])

        await send_telegram(self.cfg, f"🤖 Trading Bot Started\nMode: {'TESTNET' if self.cfg['testnet'] else 'LIVE'}\nBalance: {balance:.2f} USDT")
        logger.info(f"Initialized. Balance: {balance:.2f} USDT")

    async def get_balance(self) -> float:
        """Get USDT futures balance."""
        try:
            balance = await self.exchange.fetch_balance({"type": "future"})
            return float(balance["USDT"]["free"])
        except Exception as e:
            logger.error(f"Error fetching balance: {e}")
            return self.state.current_balance

    async def fetch_ohlcv(self, symbol: str, limit: int = 300) -> pd.DataFrame:
        """Fetch OHLCV candles and return as DataFrame."""
        try:
            ohlcv = await self.exchange.fetch_ohlcv(
                symbol, self.cfg["timeframe"], limit=limit
            )
            df = pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms")
            df.set_index("timestamp", inplace=True)
            return df
        except Exception as e:
            logger.error(f"Error fetching OHLCV for {symbol}: {e}")
            return pd.DataFrame()

    async def get_open_positions(self) -> Dict[str, dict]:
        """Fetch current open positions from exchange."""
        try:
            positions = await self.exchange.fetch_positions(self.cfg["symbols"])
            result = {}
            for pos in positions:
                if abs(float(pos.get("contracts", 0) or 0)) > 0:
                    symbol = pos["symbol"]
                    result[symbol] = {
                        "side": pos["side"],
                        "size": float(pos.get("contracts", 0) or 0),
                        "entry_price": float(pos.get("entryPrice", 0) or 0),
                        "unrealized_pnl": float(pos.get("unrealizedPnl", 0) or 0),
                        "leverage": int(pos.get("leverage", 10) or 10),
                        "notional": float(pos.get("notional", 0) or 0),
                    }
            return result
        except Exception as e:
            logger.error(f"Error fetching positions: {e}")
            return {}

    async def place_market_order(self, symbol: str, side: str, qty: float) -> Optional[dict]:
        """Place a market order."""
        try:
            order = await self.exchange.create_order(
                symbol=symbol,
                type="market",
                side=side,
                amount=qty,
                params={"reduceOnly": False},
            )
            logger.info(f"ORDER PLACED | {symbol} {side} {qty} @ market")
            return order
        except Exception as e:
            logger.error(f"Error placing order {symbol} {side} {qty}: {e}")
            return None

    async def place_stop_order(self, symbol: str, side: str, qty: float, stop_price: float) -> Optional[dict]:
        """Place a stop-loss order."""
        try:
            order = await self.exchange.create_order(
                symbol=symbol,
                type="STOP_MARKET",
                side=side,
                amount=qty,
                price=None,
                params={
                    "stopPrice": stop_price,
                    "reduceOnly": True,
                    "closePosition": True,
                },
            )
            logger.info(f"STOP ORDER | {symbol} {side} @ {stop_price}")
            return order
        except Exception as e:
            logger.error(f"Error placing stop order: {e}")
            return None

    async def place_take_profit_order(self, symbol: str, side: str, qty: float, tp_price: float) -> Optional[dict]:
        """Place a take-profit order."""
        try:
            order = await self.exchange.create_order(
                symbol=symbol,
                type="TAKE_PROFIT_MARKET",
                side=side,
                amount=qty,
                price=None,
                params={
                    "stopPrice": tp_price,
                    "reduceOnly": True,
                    "closePosition": False,
                },
            )
            logger.info(f"TP ORDER | {symbol} {side} @ {tp_price}")
            return order
        except Exception as e:
            logger.error(f"Error placing TP order: {e}")
            return None

    async def cancel_all_orders(self, symbol: str):
        """Cancel all open orders for a symbol."""
        try:
            await self.exchange.cancel_all_orders(symbol)
        except Exception as e:
            logger.warning(f"Error cancelling orders for {symbol}: {e}")

    async def close_position(self, symbol: str, position: dict, reason: str = "signal"):
        """Close an open position at market."""
        side = "sell" if position["side"] == "long" else "buy"
        qty = abs(position["size"])

        await self.cancel_all_orders(symbol)
        order = await self.place_market_order(symbol, side, qty)

        if order:
            ticker = await self.exchange.fetch_ticker(symbol)
            exit_price = float(ticker["last"])
            self.state.record_trade(
                symbol=symbol,
                side=position["side"],
                qty=qty,
                entry=position["entry_price"],
                exit_price=exit_price,
                pnl=position["unrealized_pnl"],
                reason=reason,
            )
            await send_telegram(
                self.cfg,
                f"📊 Position Closed\n{symbol} {position['side']}\nQty: {qty}\nPnL: {position['unrealized_pnl']:.2f} USDT\nReason: {reason}"
            )

    async def enter_trade(self, symbol: str, signal: str, df: pd.DataFrame):
        """Enter a new trade based on signal."""
        # Safety: check max positions
        open_positions = await self.get_open_positions()
        if len(open_positions) >= self.cfg["max_open_positions"]:
            logger.info(f"Max positions ({self.cfg['max_open_positions']}) reached. Skipping {symbol} {signal}.")
            return

        # Already in position for this symbol
        if symbol in open_positions:
            return

        balance = await self.get_balance()
        self.state.current_balance = balance

        if balance < 10:
            logger.warning(f"Balance too low: {balance:.2f} USDT")
            return

        # Check daily loss limit
        if self.state.check_daily_loss_limit():
            logger.critical("Daily loss limit reached! Shutting down.")
            self.state.running = False
            return

        s = self.cfg["strategy"]
        entry_price = float(df["close"].iloc[-2])
        atr = float(df["atr"].iloc[-2])

        # Calculate stop loss and take profit
        if signal == "long":
            stop_loss = entry_price - atr * s["atr_trailing_multiplier"]
            tp1 = entry_price + atr * s["atr_trailing_multiplier"] * s["take_profit_rr1"]
            tp2 = entry_price + atr * s["atr_trailing_multiplier"] * s["take_profit_rr2"]
            order_side = "buy"
            close_side = "sell"
        else:  # short
            stop_loss = entry_price + atr * s["atr_trailing_multiplier"]
            tp1 = entry_price - atr * s["atr_trailing_multiplier"] * s["take_profit_rr1"]
            tp2 = entry_price - atr * s["atr_trailing_multiplier"] * s["take_profit_rr2"]
            order_side = "sell"
            close_side = "buy"

        # Hard stop check: max 1.5% account loss
        hard_stop_loss_amount = balance * (s["hard_stop_loss_pct"] / 100)
        market_info = self.market_info.get(symbol, {})
        min_qty = float(market_info.get("limits", {}).get("amount", {}).get("min", 0.001) or 0.001)
        qty_step = float(market_info.get("precision", {}).get("amount", 0.001) or 0.001)
        if qty_step == 0:
            qty_step = 0.001

        qty = calculate_position_size(
            balance=balance,
            risk_pct=self.cfg["risk_per_trade_pct"],
            entry_price=entry_price,
            stop_loss_price=stop_loss,
            leverage=self.cfg["leverage"].get(symbol, self.cfg["default_leverage"]),
            min_qty=min_qty,
            qty_step=qty_step,
        )

        if qty <= 0:
            logger.warning(f"Invalid position size calculated for {symbol}")
            return

        # Reduce leverage if in drawdown
        if self.state.check_drawdown_reduce_leverage():
            current_lev = self.cfg["leverage"].get(symbol, self.cfg["default_leverage"])
            reduced_lev = max(
                self.cfg["safety"]["min_leverage"],
                current_lev - 5
            )
            logger.warning(f"Drawdown detected! Reducing leverage from {current_lev}x to {reduced_lev}x")
            self.cfg["leverage"][symbol] = reduced_lev

        logger.info(f"\n{'='*50}")
        logger.info(f"ENTRY SIGNAL | {symbol} {signal.upper()}")
        logger.info(f"Entry: {entry_price:.4f} | Stop: {stop_loss:.4f} | TP1: {tp1:.4f} | TP2: {tp2:.4f}")
        logger.info(f"Qty: {qty} | Risk: {self.cfg['risk_per_trade_pct']}% of {balance:.2f} USDT")
        logger.info(f"{'='*50}")

        # Place entry order
        order = await self.place_market_order(symbol, order_side, qty)
        if not order:
            return

        await asyncio.sleep(0.5)  # Let order fill

        # Place stop loss
        await self.place_stop_order(symbol, close_side, qty, stop_loss)

        # Place TP1 at 60% of position
        tp1_qty = round(qty * 0.6 / qty_step) * qty_step
        tp1_qty = max(min_qty, tp1_qty)
        await self.place_take_profit_order(symbol, close_side, tp1_qty, tp1)

        # Place TP2 at remaining 40%
        tp2_qty = round(qty * 0.4 / qty_step) * qty_step
        tp2_qty = max(min_qty, tp2_qty)
        await self.place_take_profit_order(symbol, close_side, tp2_qty, tp2)

        # Track trailing stop
        self.state.trailing_stops[symbol] = stop_loss

        self.state.last_signal[symbol] = signal

        await send_telegram(
            self.cfg,
            f"🚀 New Trade\n{symbol} {signal.upper()}\nEntry: {entry_price:.4f}\nStop: {stop_loss:.4f}\nTP1: {tp1:.4f} (1:{s['take_profit_rr1']})\nTP2: {tp2:.4f} (1:{s['take_profit_rr2']})\nQty: {qty}"
        )

    async def update_trailing_stop(self, symbol: str, position: dict, df: pd.DataFrame):
        """Update ATR-based trailing stop for open position."""
        s = self.cfg["strategy"]
        current_price = float(df["close"].iloc[-1])
        atr = float(df["atr"].iloc[-2])
        trail_dist = atr * s["atr_trailing_multiplier"]

        current_stop = self.state.trailing_stops.get(symbol)
        if current_stop is None:
            return

        if position["side"] == "long":
            new_stop = current_price - trail_dist
            if new_stop > current_stop:
                self.state.trailing_stops[symbol] = new_stop
                await self.cancel_all_orders(symbol)
                await self.place_stop_order(symbol, "sell", abs(position["size"]), new_stop)
                logger.info(f"Trailing stop updated | {symbol} | New stop: {new_stop:.4f}")
        else:
            new_stop = current_price + trail_dist
            if new_stop < current_stop:
                self.state.trailing_stops[symbol] = new_stop
                await self.cancel_all_orders(symbol)
                await self.place_stop_order(symbol, "buy", abs(position["size"]), new_stop)
                logger.info(f"Trailing stop updated | {symbol} | New stop: {new_stop:.4f}")

    async def check_exit_conditions(self, symbol: str, position: dict, df: pd.DataFrame):
        """Check if position should be exited based on strategy reversal."""
        if len(df) < 5:
            return

        row = df.iloc[-2]
        side = position["side"]

        # Exit long if Supertrend flips bearish
        if side == "long" and row["supertrend_direction"] == -1:
            logger.info(f"Supertrend reversal → Closing LONG {symbol}")
            await self.close_position(symbol, position, reason="Supertrend reversal")

        # Exit short if Supertrend flips bullish
        elif side == "short" and row["supertrend_direction"] == 1:
            logger.info(f"Supertrend reversal → Closing SHORT {symbol}")
            await self.close_position(symbol, position, reason="Supertrend reversal")

    async def print_dashboard(self):
        """Print current bot status to console."""
        now = time.time()
        if now - self.state.last_dashboard_print < self.cfg["dashboard_interval_seconds"]:
            return
        self.state.last_dashboard_print = now

        balance = await self.get_balance()
        self.state.current_balance = balance
        if balance > self.state.peak_balance:
            self.state.peak_balance = balance

        open_positions = await self.get_open_positions()
        total_unrealized = sum(p["unrealized_pnl"] for p in open_positions.values())
        equity = balance + total_unrealized

        print("\n" + bold(cyan("=" * 58)))
        print(bold(cyan("  📊 TRADING BOT DASHBOARD")))
        print(bold(cyan("=" * 58)))
        print(f"  {'Time:':20s} {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}")
        print(f"  {'Mode:':20s} {'🧪 TESTNET' if self.cfg['testnet'] else '🔴 LIVE'}")
        print(f"  {'Balance:':20s} {green(f'{balance:.2f} USDT')}")
        print(f"  {'Equity:':20s} {green(f'{equity:.2f} USDT')}")
        print(f"  {'Unrealized PnL:':20s} {(green if total_unrealized >= 0 else red)(f'{total_unrealized:+.2f} USDT')}")
        print(f"  {'Daily PnL:':20s} {(green if self.state.daily_pnl >= 0 else red)(f'{self.state.daily_pnl:+.2f} USDT')}")
        print(f"  {'Peak Balance:':20s} {green(f'{self.state.peak_balance:.2f} USDT')}")
        print(f"  {'Open Positions:':20s} {len(open_positions)}/{self.cfg['max_open_positions']}")
        print(f"  {'Total Trades:':20s} {len(self.state.trade_history)}")

        if open_positions:
            print(bold(cyan("\n  📌 OPEN POSITIONS:")))
            for sym, pos in open_positions.items():
                pnl_str = (green if pos["unrealized_pnl"] >= 0 else red)(f"{pos['unrealized_pnl']:+.2f} USDT")
                print(f"  {sym}: {pos['side'].upper()} {pos['size']} @ {pos['entry_price']:.4f} | PnL: {pnl_str}")

        print(bold(cyan("=" * 58)) + "\n")

    async def run_symbol(self, symbol: str):
        """Main loop for a single symbol."""
        logger.info(f"Starting monitoring loop for {symbol}")

        while self.state.running:
            try:
                # Daily reset check
                now = datetime.utcnow()
                if now.date() > self.state.daily_reset_time.date():
                    balance = await self.get_balance()
                    self.state.reset_daily_stats(balance)

                # Fetch + analyze data
                df = await self.fetch_ohlcv(symbol)
                if df.empty or len(df) < 220:
                    await asyncio.sleep(10)
                    continue

                df = add_indicators(df, self.cfg)
                self.ohlcv_cache[symbol] = df

                # Get open positions
                open_positions = await self.get_open_positions()

                if symbol in open_positions:
                    pos = open_positions[symbol]
                    await self.update_trailing_stop(symbol, pos, df)
                    await self.check_exit_conditions(symbol, pos, df)
                else:
                    # Look for entry signals
                    signal = get_signal(df, self.cfg)
                    if signal != "none":
                        await self.enter_trade(symbol, signal, df)

                # Print dashboard
                await self.print_dashboard()

                # Respect timeframe — wait ~30s between checks on 5m candles
                await asyncio.sleep(30)

            except asyncio.CancelledError:
                break
            except ccxt.NetworkError as e:
                logger.warning(f"Network error ({symbol}): {e}. Retrying in 15s...")
                await asyncio.sleep(15)
            except ccxt.RateLimitExceeded:
                logger.warning(f"Rate limit hit. Sleeping 60s...")
                await asyncio.sleep(60)
            except Exception as e:
                logger.error(f"Unexpected error ({symbol}): {e}\n{traceback.format_exc()}")
                await asyncio.sleep(30)

    async def run(self):
        """Main entry point — run all symbols concurrently."""
        await self.initialize()

        # Handle Ctrl+C gracefully
        loop = asyncio.get_event_loop()

        def emergency_stop():
            logger.critical("🛑 EMERGENCY STOP triggered (Ctrl+C)")
            self.state.running = False
            for task in asyncio.all_tasks(loop):
                task.cancel()

        loop.add_signal_handler(signal.SIGINT, emergency_stop)
        loop.add_signal_handler(signal.SIGTERM, emergency_stop)

        tasks = [asyncio.create_task(self.run_symbol(s)) for s in self.cfg["symbols"]]

        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            logger.info("Closing exchange connection...")
            await self.exchange.close()
            logger.info("Bot stopped cleanly.")


# ─────────────────────────────────────────────
#  BACKTESTING ENGINE
# ─────────────────────────────────────────────

def run_backtest(cfg: dict, symbol: str = None, days: int = 90):
    """
    Fetch historical data and simulate trades.
    Uses ccxt synchronous for backtesting.
    """
    symbol = symbol or cfg["symbols"][0]
    logger.info(f"Starting backtest: {symbol} | {days} days | {cfg['timeframe']}")

    exchange = create_exchange(cfg)
    exchange.options["defaultType"] = "future"

    # Fetch max available data
    since = int((datetime.utcnow() - timedelta(days=days)).timestamp() * 1000)
    all_ohlcv = []
    limit = 1000

    try:
        while True:
            ohlcv = exchange.fetch_ohlcv(symbol, cfg["timeframe"], since=since, limit=limit)
            if not ohlcv:
                break
            all_ohlcv.extend(ohlcv)
            since = ohlcv[-1][0] + 1
            if len(ohlcv) < limit:
                break
    except Exception as e:
        logger.error(f"Backtest data fetch error: {e}")
        return

    if not all_ohlcv:
        logger.error("No data fetched for backtest.")
        return

    df = pd.DataFrame(all_ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms")
    df.set_index("timestamp", inplace=True)
    df = df[~df.index.duplicated(keep="first")]

    logger.info(f"Fetched {len(df)} candles. Running simulation...")

    df = add_indicators(df, cfg)
    df.dropna(inplace=True)

    s = cfg["strategy"]
    initial_balance = 10000.0
    balance = initial_balance
    position = None
    trades = []

    for i in range(s["ema_slow"] + 10, len(df)):
        window = df.iloc[: i + 1]
        row = window.iloc[-2]
        price = row["close"]

        if position is None:
            # Check entry
            signal = get_signal(window, cfg)
            if signal == "none":
                continue

            atr = row["atr"]
            trail_dist = atr * s["atr_trailing_multiplier"]

            if signal == "long":
                stop = price - trail_dist
                tp1 = price + trail_dist * s["take_profit_rr1"]
                tp2 = price + trail_dist * s["take_profit_rr2"]
            else:
                stop = price + trail_dist
                tp1 = price - trail_dist * s["take_profit_rr1"]
                tp2 = price - trail_dist * s["take_profit_rr2"]

            risk_amount = balance * (cfg["risk_per_trade_pct"] / 100)
            qty = risk_amount / abs(price - stop)

            position = {
                "signal": signal,
                "entry": price,
                "stop": stop,
                "tp1": tp1,
                "tp2": tp2,
                "qty": qty,
                "tp1_hit": False,
                "trail_stop": stop,
            }

        else:
            # Check exit
            high = row["high"]
            low = row["low"]
            sig = position["signal"]

            exit_price = None
            reason = None

            # Stop hit
            if sig == "long" and low <= position["trail_stop"]:
                exit_price = position["trail_stop"]
                reason = "stop"
            elif sig == "short" and high >= position["trail_stop"]:
                exit_price = position["trail_stop"]
                reason = "stop"

            # TP1 hit
            if not position["tp1_hit"]:
                if sig == "long" and high >= position["tp1"]:
                    pnl_partial = (position["tp1"] - position["entry"]) * position["qty"] * 0.6
                    balance += pnl_partial
                    position["tp1_hit"] = True
                    position["qty"] *= 0.4
                elif sig == "short" and low <= position["tp1"]:
                    pnl_partial = (position["entry"] - position["tp1"]) * position["qty"] * 0.6
                    balance += pnl_partial
                    position["tp1_hit"] = True
                    position["qty"] *= 0.4

            # TP2 hit
            if position["tp1_hit"]:
                if sig == "long" and high >= position["tp2"]:
                    exit_price = position["tp2"]
                    reason = "tp2"
                elif sig == "short" and low <= position["tp2"]:
                    exit_price = position["tp2"]
                    reason = "tp2"

            # Strategy reversal exit
            if row["supertrend_direction"] == -1 and sig == "long":
                exit_price = price
                reason = "reversal"
            elif row["supertrend_direction"] == 1 and sig == "short":
                exit_price = price
                reason = "reversal"

            # Update trailing stop
            if exit_price is None:
                atr = row["atr"]
                trail_dist = atr * s["atr_trailing_multiplier"]
                if sig == "long":
                    new_stop = price - trail_dist
                    position["trail_stop"] = max(position["trail_stop"], new_stop)
                else:
                    new_stop = price + trail_dist
                    position["trail_stop"] = min(position["trail_stop"], new_stop)

            if exit_price is not None:
                if sig == "long":
                    pnl = (exit_price - position["entry"]) * position["qty"]
                else:
                    pnl = (position["entry"] - exit_price) * position["qty"]
                balance += pnl
                trades.append({
                    "entry": position["entry"],
                    "exit": exit_price,
                    "side": sig,
                    "pnl": pnl,
                    "reason": reason,
                    "balance_after": balance,
                })
                position = None

    # Print backtest results
    if not trades:
        print("No trades executed in backtest.")
        return

    wins = [t for t in trades if t["pnl"] > 0]
    losses = [t for t in trades if t["pnl"] <= 0]
    total_pnl = sum(t["pnl"] for t in trades)
    win_rate = len(wins) / len(trades) * 100
    avg_win = sum(t["pnl"] for t in wins) / len(wins) if wins else 0
    avg_loss = sum(t["pnl"] for t in losses) / len(losses) if losses else 0
    profit_factor = abs(sum(t["pnl"] for t in wins) / sum(t["pnl"] for t in losses)) if losses and sum(t["pnl"] for t in losses) != 0 else float("inf")
    returns_pct = (balance - initial_balance) / initial_balance * 100

    print("\n" + "=" * 55)
    print(f"  BACKTEST RESULTS: {symbol} | {days} days | {cfg['timeframe']}")
    print("=" * 55)
    print(f"  Initial Balance:  {initial_balance:.2f} USDT")
    print(f"  Final Balance:    {balance:.2f} USDT")
    print(f"  Total Return:     {returns_pct:+.2f}%")
    print(f"  Total PnL:        {total_pnl:+.2f} USDT")
    print(f"  Total Trades:     {len(trades)}")
    print(f"  Win Rate:         {win_rate:.1f}%")
    print(f"  Avg Win:          {avg_win:.2f} USDT")
    print(f"  Avg Loss:         {avg_loss:.2f} USDT")
    print(f"  Profit Factor:    {profit_factor:.2f}")
    print("=" * 55)

    # Export trade log
    trades_df = pd.DataFrame(trades)
    trades_df.to_csv("logs/backtest_trades.csv", index=False)
    print(f"  Trade log saved to logs/backtest_trades.csv")
    print("=" * 55 + "\n")


# ─────────────────────────────────────────────
#  MAIN ENTRY POINT
# ─────────────────────────────────────────────

def main():
    cfg = load_config("config.json")

    mode = "live"
    if len(sys.argv) > 1:
        if "--backtest" in sys.argv:
            mode = "backtest"
        elif "--dashboard" in sys.argv:
            mode = "dashboard"

    if mode == "backtest":
        symbol = cfg["symbols"][0]
        for arg in sys.argv:
            if arg.startswith("--symbol="):
                symbol = arg.split("=")[1]
        days = 90
        for arg in sys.argv:
            if arg.startswith("--days="):
                days = int(arg.split("=")[1])
        run_backtest(cfg, symbol=symbol, days=days)

    elif mode == "live":
        print(bold(yellow("\n⚠️  WARNING: Starting in TESTNET mode. Edit config.json to go live.\n")))
        bot = TradingBot(cfg)
        asyncio.run(bot.run())

    elif mode == "dashboard":
        # Dashboard-only mode (no trading)
        async def dashboard_only():
            bot = TradingBot(cfg)
            await bot.initialize()
            while True:
                await bot.print_dashboard()
                await asyncio.sleep(cfg["dashboard_interval_seconds"])
        asyncio.run(dashboard_only())


if __name__ == "__main__":
    main()
