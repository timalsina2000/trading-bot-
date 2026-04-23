# BTC/USDT Multi-Timeframe Trading Bot

Python bot with multi-timeframe signal scoring, adaptive risk controls, paper-trade tracking, and historical backtesting.

## What Improved

- Better signal precision:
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

## Run Backtest

PowerShell:

```powershell
$env:RUN_BACKTEST = "1"
python main.py
```

Optional timeframe env:

```powershell
$env:BACKTEST_TIMEFRAME = "5m"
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

## Notes

- Default mode is paper trading (`PAPER_MODE = True`).
- Live execution is still intentionally disabled in `execute_trade()`.
- Tune thresholds in `main.py` for your symbol and exchange behavior.
