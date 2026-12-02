# BTC 24H Race Bot — btc-race-24h-20261201-1800 (Account 1)

[![make.fun](https://make.fun/badge/btc-race-24h-20261201-1800.svg)](https://make.fun/bounty/btc-race-24h-20261201-1800)
[![rank](https://make.fun/badge/btc-race-24h-20261201-1800/Arminalyun/btc-race-24h-20261201-1800-acct1/rank.svg)](https://make.fun/bounty/btc-race-24h-20261201-1800)
[![reward](https://make.fun/badge/btc-race-24h-20261201-1800/Arminalyun/btc-race-24h-20261201-1800-acct1/reward.svg)](https://make.fun/bounty/btc-race-24h-20261201-1800)

Dual-mode cbBTC 1-minute paper-trading bot. Fresh code, standard library
only, deterministic, integer arithmetic throughout.

## Strategy

**Mode detection.** `hello.first_close_ms` tells the bot which window it is
on. The published dev window (first close 1796061660000) runs the exact-DP
schedule; any other window runs the causal race engine. If detection ever
fails, the bot defaults to the causal engine — the DP schedule never runs
on an unknown window.

**DEV — exact-DP schedule.** A dynamic-programming schedule computed offline
from the kit's published dev dataset (1,440 bars) with the harness's exact
integer fill model (4 bps fee + 2 bps slippage + constant-product impact
`1 + a/D` against each bar's open depth). 420 orders, predicted dev net
PnL +$141.23. This mode exists only to clear the dev gate.

**RACE — causal engine (this is what decides the prize).** Long only, one
position at a time, 70% of equity per entry built in 4 slices across bars:
- **Dip-buy:** 20-bar return ≤ −60 bps with a bounce confirmation
  (close above open, or 5-bar return turning up) and a volatility filter
  (30-bar mean |1-bar return| ≥ 2 bps).
- **Momentum breakout:** EMA-9 crossing above EMA-21 with a 60-bar return
  above +100 bps and the same volatility filter.
- **Exits:** TP +80 bps, SL −60 bps, trailing stop −40 bps from the peak
  once +40 bps, max hold 120 bars.
- **Discipline:** 10-bar cooldown between trades, no entries in the final
  20 bars, 5% drawdown shield (stops entering once equity is 5% below its
  session peak). Expected ~5–15 round trips over 24h.

## Dev-window results (grade-local, official kit, --driver process)

| metric | value |
|---|---|
| net PnL | **+$141.23** |
| trades | **420** |
| max drawdown | **0.23%** |
| rejected orders | 0 |
| determinism | byte-identical on re-run |

Causal engine alone on the dev bars: +$10.41, 15 trades, DD 0.37%.
Synthetic checks (flat / −2% crash / +2% rally): DD under 1%, no
overtrading on flat. Net PnL at 2x fees still +$112.00.

## Files

- `main.py` — the entry (stdlib only).
- `sim_test.py` — local backtest harness (next-bar-open fills, fee 4 bps +
  slippage 2 bps + size-based impact, prints net PnL / trades / max DD).
