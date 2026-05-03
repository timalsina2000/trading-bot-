# BTC/USDT Day/Swing Trading Signal Bot

Python bot with day-trading and swing-trading signal scoring, adaptive risk controls, paper-trade tracking, MongoDB logging, and historical backtesting.

## What Improved

- Better signal precision:
  - Default mode is now `STRATEGY_MODE=day_swing`, not 5-minute scalping
  - Default entry timeframe is `1h`
  - Use `ENTRY_TIMEFRAME=30m` for faster day-trading signals
  - Targets are now `TP1 = 3R` and `TP2 = 4R`
  - EMA + RSI + MACD + breakout + multi-candle pattern checks (engulfing, pin bar, inside bar)
  - Volume spike confirmation
  - Support/resistance confluence
  - Simple order block confluence
  - No-trade cooldown after oversized candles
  - Breakout requires recent consolidation
- Adaptive risk management:
  - Dynamic risk percent from confidence + volatility
  - Dynamic ATR stop width by trend/chop regime
  - ATR-based trailing logic after TP1
  - Max-drawdown and consecutive-loss pause guard
- Backtesting:
  - Historical simulation with slippage + fee modeling
  - Win rate, payoff ratio, average duration, Sharpe-like metric, net PnL, max drawdown
  - Per-signal/per-trade CSV outputs
- Data quality and resilience:
  - OHLCV sanitation (NaNs, malformed candles, outliers)
  - Periodic exchange-client refresh
- Analytics/logging:
  - Logs accepted and rejected signals
  - Logs closed paper and backtest trades

## Files

- `main.py` - strategy, risk, runtime loop, tests, backtest runner
- `logs/signals.csv` - all generated signals with reasons + filter rejections
- `logs/paper_trades.csv` - closed paper trades
- `logs/backtest_trades.csv` - closed backtest trades

## Install

```bash
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Run Bot (Paper Mode)

```bash
python main.py
```

Default day/swing mode checks for a new signal every 1 hour:

```powershell
$env:STRATEGY_MODE = "day_swing"
$env:ENTRY_TIMEFRAME = "1h"
$env:POLL_SECONDS = "3600"
$env:RR_TP1 = "3.0"
$env:RR_TP2 = "4.0"
python main.py
```

Faster day-trading mode checks every 30 minutes:

```powershell
$env:STRATEGY_MODE = "day_swing"
$env:ENTRY_TIMEFRAME = "30m"
$env:POLL_SECONDS = "1800"
$env:RR_TP1 = "3.0"
$env:RR_TP2 = "4.0"
python main.py
```

## Run Backtest

PowerShell:

```powershell
$env:RUN_BACKTEST = "1"
$env:STRATEGY_MODE = "day_swing"
$env:ENTRY_TIMEFRAME = "1h"
python main.py
```

Backtest 30-minute day trading:

```powershell
$env:RUN_BACKTEST = "1"
$env:STRATEGY_MODE = "day_swing"
$env:ENTRY_TIMEFRAME = "30m"
python main.py
```

## Optional High-Impact News Filter

Set `NEWS_EVENTS_JSON` to a local JSON file path:

```json
{
  "high_impact_events": [
    "2026-04-24T12:30:00Z",
    "2026-04-24T18:00:00Z"
  ]
}
```

PowerShell:

```powershell
$env:NEWS_EVENTS_JSON = "E:\trading-bot\events.json"
```

The bot avoids entries within +/-45 minutes of listed timestamps.

## MongoDB + ML Training Pipeline

Set MongoDB credentials in a local `.env` file or environment variables. Do not hardcode passwords in `main.py`.

```powershell
$env:MONGO_URI = "mongodb+srv://USER:PASSWORD@cluster.mongodb.net/?retryWrites=true&w=majority"
$env:MONGO_DB_NAME = "trading_bot"
```

When `MONGO_URI` is present, the bot stores signal context in `signals` and closed trade outcomes in `trades`.
MongoDB connects lazily on the first write, so tests/imports do not need a network connection.

Each MongoDB document includes:

- `run_type`: `backtest`, `paper`, or `live`
- `run_id`: unique ID for the bot run
- `strategy_version`
- `model_version`

Pipeline:

```text
Market Data
  -> Day/Swing Strategy Engine
  -> Feature Builder
  -> Optional ML win-probability / expected-R filter
  -> Paper Trade / Backtest
  -> MongoDB Trade Database
  -> Training Pipeline
```

Train the first supervised ML filter after you have enough clean closed paper/live trades. The default minimum is 200 trades and excludes backtests:

```powershell
python train_model.py
```

Optional training filters:

```powershell
$env:MIN_TRAIN_ROWS = "200"
$env:TRAIN_RUN_TYPES = "paper,live"
$env:TRAIN_SYMBOL = "BTC/USDT"
```

Enable the trained model as a decision filter:

```powershell
$env:ML_ENABLED = "1"
$env:ML_MODEL_PATH = "models\smc_filter.pkl"
$env:ML_MIN_WIN_PROB = "0.58"
$env:ML_MIN_EXPECTED_R = "0.15"
python main.py
```

The ML layer filters SMC setups; it does not guarantee profit. Train on both wins and losses so the model can learn what to avoid.

## Real-Time Price Stream

The bot can listen to Binance Futures BTCUSDT tick trades, live klines, and depth updates for output and Mongo signal storage:

```powershell
$env:REALTIME_PRICE_SOURCE = "binance_ws"
```

Default combined stream:

```text
wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@kline_1m/btcusdt@kline_5m/btcusdt@kline_15m/btcusdt@kline_1h/btcusdt@bookTicker/btcusdt@depth
```

The WebSocket trade price is used for live display/storage. Kline snapshots are stored under `live_market.klines` with `open`, `high`, `low`, `close`, `volume`, and `is_closed`. Best bid/ask is stored from `bookTicker` under `live_market.order_book`; raw depth changes are stored under `live_market.depth_update`. Strategy entries now use completed `ENTRY_TIMEFRAME` candles.

## Notes

- Default mode is paper trading (`PAPER_MODE = True`).
- Live execution is still intentionally disabled in `execute_trade()`.
- Tune thresholds in `main.py` for your symbol and exchange behavior.


.\.venv\Scripts\Activate.ps1
python main.py
