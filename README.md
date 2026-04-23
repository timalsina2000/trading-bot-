# 📈 BTC/USDT Multi-Timeframe Trading Bot

A Python-based algorithmic trading bot for BTC/USDT that analyzes multiple timeframes and generates buy/sell signals using technical indicators. Runs in **paper mode** by default — no real orders are placed.

---

## Features

- Multi-timeframe analysis (5m, 15m, 1h, 4h)
- Technical indicators: EMA crossover, RSI, ATR, breakout detection
- Bullish/bearish engulfing candle confirmation
- Confidence-scored signals (High / Medium / Low)
- ATR-based stop loss and dual take-profit levels
- Paper mode (safe by default — no live trades)
- Works without any API key using Binance public REST
- Optional `ccxt` support for broader exchange compatibility
- Built-in test suite

---

## Requirements

- Python 3.8+
- `pandas`
- `ccxt` *(optional — falls back to Binance public REST if not installed)*

Install dependencies:

```bash
pip install pandas
# Optional:
pip install ccxt
```

---

## Quick Start

```bash
python main.py
```

The bot will:
1. Run the built-in test suite
2. Connect to Binance public API
3. Fetch OHLCV data across 4 timeframes
4. Print a trading signal every 60 seconds

---

## Configuration

All settings are at the top of `main.py`:

| Variable | Default | Description |
|---|---|---|
| `SYMBOL` | `BTC/USDT` | Trading pair |
| `EXCHANGE_NAME` | `binance` | Exchange (only Binance supported) |
| `POLL_SECONDS` | `60` | How often to re-analyze (seconds) |
| `RISK_REWARD_1` | `1.5` | Risk/reward ratio for TP1 |
| `RISK_REWARD_2` | `2.5` | Risk/reward ratio for TP2 |
| `ATR_MULTIPLIER` | `1.2` | ATR multiplier for stop loss distance |
| `TREND_EMA_FAST` | `20` | Fast EMA period |
| `TREND_EMA_SLOW` | `50` | Slow EMA period |
| `RSI_PERIOD` | `14` | RSI period |
| `PAPER_MODE` | `True` | If `True`, no live orders are placed |
| `DEFAULT_LIMIT` | `300` | Number of candles to fetch per timeframe |

---

## Signal Output

Each cycle prints a signal like this:

```
======================================================================
ACTION      : BUY
CONFIDENCE  : High
ENTRY       : 67432.15
STOP LOSS   : 66891.30
TP1         : 68243.50
TP2         : 68981.20
REASON      : 4H bullish trend | 1H bullish structure | 15M bullish breakout | 5M bullish confirmation candle | 15M RSI supports upside
======================================================================
```

**Actions:** `BUY` | `SELL` | `WAIT`  
**Confidence levels:** `High` (score ≥ 5) | `Medium` (score ≥ 3) | `Low` (score < 3)

---

## Strategy Logic

Signals are generated using a scoring system across four timeframes:

| Condition | Points |
|---|---|
| 4H EMA bullish/bearish trend | ±2 |
| 1H EMA bullish/bearish structure | ±2 |
| 15M breakout above/below 10-period high/low | ±1 |
| 5M engulfing candle confirmation | ±1 |
| 15M RSI > 55 (bullish) or < 45 (bearish) | ±1 |

A **BUY** or **SELL** signal is only issued when the score reaches **5 or above** with no conflicting bias.

### Trade Levels

- **Stop Loss:** `entry ± (ATR × ATR_MULTIPLIER)`, minimum 0.2% of entry
- **TP1:** `entry ± (risk × RISK_REWARD_1)`
- **TP2:** `entry ± (risk × RISK_REWARD_2)`

---

## Data Source

By default, the bot uses the **Binance public REST API** — no API key needed:

```
GET https://api.binance.com/api/v3/klines
```

If `ccxt` is installed, it is used automatically instead.

> **Note for users in Nepal / restricted regions:** Binance may be geo-blocked. Use a VPN or switch `BINANCE_PUBLIC_API` to a mirror endpoint like `https://api1.binance.com/api/v3/klines`.

---

## Running Tests

Tests run automatically before the main loop. To run them standalone:

```python
# At the bottom of main.py, comment out main() and run:
run_tests()
```

The test suite covers:
- Trend bias detection (bullish / bearish / range)
- Confidence label thresholds
- Trade level calculations (BUY and SELL)
- Candle confirmation patterns
- Full signal generation with mock data

---

## Live Trading

Live order execution is **intentionally disabled**. To enable it:

1. Set `PAPER_MODE = False`
2. Implement the `execute_trade()` function with your broker/exchange API
3. Handle authentication, position sizing, and risk management

> ⚠️ **Warning:** Algorithmic trading carries significant financial risk. Always backtest thoroughly and never risk capital you cannot afford to lose.

---

## Project Structure

```
main.py          # All bot logic in a single file
README.md        # This file
```

---

## License

MIT — use freely, at your own risk.