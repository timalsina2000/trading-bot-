# 🤖 Binance USDT-M Perpetual Futures Trading Bot

> **Strategy:** Supertrend (10,3) + EMA 50/200 Crossover + RSI(14) Filter  
> **Risk Management:** ATR Trailing Stop + 1:3 / 1:5 Take-Profits + Isolated Margin  
> **Safety:** Testnet by default, daily loss limit, drawdown leverage reducer  

---

## ⚡ Quick Start

### 1. Install dependencies
```bash
pip install ccxt pandas pandas-ta aiohttp colorama python-telegram-bot
```

### 2. Get Testnet API Keys
- Go to: https://testnet.binancefuture.com/
- Register and generate API Key + Secret
- Paste into `config.json`

### 3. Run in testnet (safe mode)
```bash
python main.py
```

### 4. Run backtest
```bash
python main.py --backtest
python main.py --backtest --symbol=ETH/USDT:USDT --days=180
```

### 5. Dashboard only
```bash
python main.py --dashboard
```

### 6. Go LIVE (⚠️ REAL MONEY)
Set `"testnet": false` and add your live API keys to `config.json`.

---

## 📐 Strategy Logic

```
LONG Entry (all must be true on last complete candle):
  ✅ Supertrend direction = bullish (price above supertrend line)
  ✅ EMA 50 > EMA 200 (uptrend)
  ✅ RSI(14) > 50
  ✅ [Aggressive mode] Volume surge + Breakout above 20-bar high

SHORT Entry (all must be true):
  ✅ Supertrend direction = bearish
  ✅ EMA 50 < EMA 200 (downtrend)
  ✅ RSI(14) < 50

Exit:
  🛑 ATR trailing stop (updated every candle)
  🎯 TP1 at 1:3 RR — closes 60% of position
  🎯 TP2 at 1:5 RR — closes remaining 40%
  🔄 Supertrend reversal — full market close
```

---

## ⚙️ Config Reference

| Key | Default | Description |
|---|---|---|
| `testnet` | `true` | Use Binance testnet |
| `symbols` | `["BTC/USDT:USDT"]` | Trading pairs (CCXT perp format) |
| `leverage` | `10` | Per-symbol leverage |
| `risk_per_trade_pct` | `1.5` | % of balance risked per trade |
| `max_open_positions` | `3` | Max concurrent positions |
| `timeframe` | `"5m"` | Candle timeframe |
| `strategy.aggressive_mode` | `false` | Add volume/breakout filters |
| `safety.max_daily_loss_pct` | `5.0` | Auto-shutdown daily loss limit |
| `safety.drawdown_reduce_leverage_threshold` | `10.0` | Auto-reduce leverage on drawdown |

---

## 🔒 Safety Features

- **TESTNET by default** — no real money until you change config
- **Isolated margin** — max loss is margin on that position only
- **Daily loss limit** — auto-shutdown at configured % drawdown
- **Drawdown leverage reduction** — auto-lowers leverage during losing streaks
- **ATR-based stops** — stops adapt to volatility, not fixed %
- **No martingale** — fixed risk % per trade, no doubling down
- **Ctrl+C** — clean emergency stop, no hanging orders

---

## 📊 Backtest Output Example

```
=======================================================
  BACKTEST RESULTS: BTC/USDT:USDT | 90 days | 5m
=======================================================
  Initial Balance:  10000.00 USDT
  Final Balance:    18420.50 USDT
  Total Return:     +84.21%
  Total Trades:     47
  Win Rate:         61.7%
  Avg Win:          312.40 USDT
  Avg Loss:         -148.20 USDT
  Profit Factor:    2.14
=======================================================
```
*(Hypothetical example — results will vary)*

---

## 📁 File Structure

```
├── main.py              # Main bot + strategy + backtester
├── config.json          # Your config (API keys, settings)
├── requirements.txt     # Python dependencies
├── README.md            # This file
└── logs/
    ├── trading_bot.log  # Full log file
    └── backtest_trades.csv  # Backtest trade-by-trade log
```

---

## ⚠️ Disclaimer

This bot is for **educational purposes**. Futures trading involves substantial risk of loss. Never trade with money you can't afford to lose. Past backtest performance does not guarantee future results. Always start on testnet.
