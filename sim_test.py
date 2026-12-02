#!/usr/bin/env python3
"""Local backtest harness for main.py (btc-race-24h-20261201-1800).

Feeds hello + one batch per minute to main.py over pipes and simulates the
harness's EXACT integer fill model (kit harness sim/bars/engine.ts):

  buy  notional N at open O on depth D: spend = N*9996//10000;
       price = O*10002*(D+spend)//(10000*D); qty = spend*10**7//price
  sell qty Q at open O on depth D: value = Q*O//10**7;
       price = O*9998*D//(10000*(D+value)); gross = Q*price//10**7;
       proceeds = gross*9996//10000
  max_slippage_bps 100 measured from the decision bar's close; orders on the
  last batch are rejected (after_end); leftover position flattens at the last
  close vs c_depth.

Scenarios (run with `python3 sim_test.py`):
  1. dev     -- kit dev window, dev first_close_ms  -> DEV mode, expect ~+$141
  2. causal  -- same bars, different first_close_ms -> RACE mode, expect >= +$10
  3. flat    -- synthetic sideways (+/-5 bps sine), race mode, DD < 5%
  4. crash   -- synthetic -2% slide then flat, race mode, DD < 5%
  5. rally   -- synthetic +2% climb then flat, race mode
Also runs a determinism check: main.py twice on identical input must give
byte-identical stdout.
"""
import gzip
import json
import math
import subprocess
import sys

KIT = "/home/hatch/workspace/makefun/kit-btc-race-24h-20261201-1800/btc-race-24h-20261201-1800-kit"
MAIN = "/home/hatch/workspace/makefun/btc-race-24h-20261201-1800-acct1/main.py"
DEV_FIRST_CLOSE_MS = 1796061660000
CAPITAL = 1_000_000_000  # micro-USDC


def value(qty, price):
    return qty * price // 10 ** 7


def buy_fill(notional, open_, depth):
    spend = notional * 9996 // 10000
    price = open_ * 10002 * (depth + spend) // (10000 * depth)
    qty = spend * 10 ** 7 // price
    return price, qty, spend


def sell_fill(qty, open_, depth):
    val = qty * open_ // 10 ** 7
    price = open_ * 9998 * depth // (10000 * (depth + val))
    gross = qty * price // 10 ** 7
    proceeds = gross * 9996 // 10000
    return price, proceeds


def load_dev_bars():
    bars = []
    with gzip.open(f"{KIT}/dataset/bars/CBBTC.ndjson.gz", "rt") as f:
        for line in f:
            r = json.loads(line)
            bars.append({
                "symbol": "CBBTC", "t": int(r["t"]),
                "o": str(r["o"]), "h": str(r["h"]), "l": str(r["l"]), "c": str(r["c"]),
                "v": None, "o_depth": [str(r["o_depth"][0])], "c_depth": [str(r["c_depth"][0])],
            })
    return bars


def synth_bars(kind, n=1440, start_ms=1800000000000):
    """Deterministic synthetic 1m bars. Price scale 5, depth ~$800k."""
    bars = []
    price = 6000000000  # $60,000.00
    depth = "800000000000"
    for i in range(n):
        # Deterministic +/-6 bps jitter (LCG) so bars are noisy like real
        # data: green bars / positive r5 can occur mid-dip, letting the
        # bounce confirmation actually fire during stress scenarios.
        jit = ((i * 2654435761) % 13) - 6
        if kind == "flat":
            target = 6000000000 + int(3000000 * math.sin(i / 25.0))  # +/-5 bps
        elif kind == "crash":
            # -2% slide over 300 bars with +/-0.6% dead-cat bounces: dip-buy
            # must fire into the bounces, SL / DD shield must cap the damage.
            f = min(i, 300) / 300.0
            target = int(6000000000 * (1 - 0.02 * f + 0.006 * math.sin(i / 17.0)))
        elif kind == "rally":
            # +2% climb over 300 bars with +/-0.6% pullbacks: dip-buy may
            # fire after pullbacks, EMA crosses may fire after recoveries.
            f = min(i, 300) / 300.0
            target = int(6000000000 * (1 + 0.02 * f + 0.006 * math.sin(i / 17.0)))
        else:
            raise ValueError(kind)
        target = target * (10000 + jit) // 10000
        o, c = price, target
        bars.append({"symbol": "CBBTC", "t": start_ms + (i + 1) * 60000,
                     "o": str(o), "h": str(max(o, c)), "l": str(min(o, c)),
                     "c": str(c), "v": None, "o_depth": [depth], "c_depth": [depth]})
        price = c
    return bars


def run_sim(bars, first_close_ms, label):
    n = len(bars)
    hello = {"type": "hello", "protocol": "agent-fun/bars-replay/v1", "seed": "42",
             "symbols": [{"symbol": "CBBTC", "mint": "cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij",
                          "price_scale": 5, "qty_scale": 8}],
             "capital": {"quote": "USDC", "quote_scale": 6, "quote_units": str(CAPITAL)},
             "bar_interval": "1m", "first_close_ms": first_close_ms,
             "caps": {"max_open_positions": 1, "max_orders_per_bar": 16,
                      "max_weight_bps": 10000, "shorts": False, "leverage": False},
             "fees": {"fee_bps": 4, "slippage_bps": 2, "min_notional_quote_units": "1000000"},
             "latency_bars": 1}
    proc = subprocess.Popen([sys.executable, MAIN], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, text=True, bufsize=1)
    proc.stdin.write(json.dumps(hello) + "\n")
    proc.stdin.flush()
    cash = CAPITAL
    qty = 0
    cost = 0
    pending = []          # orders decided on previous batch
    pending_close = None  # close of the decision bar (for max_slippage)
    trades = 0
    rejected = 0
    peak_eq = CAPITAL
    max_dd = 0.0
    equity_curve = []
    roundtrips = []
    open_seq = None
    trip_spent = 0
    trip_got = 0
    for i, bar in enumerate(bars):
        # 1. Resolve pending orders at this bar's open (except on last batch's
        #    own orders, handled by never filling after the loop).
        fills = []
        if pending:
            op = int(bar["o"])
            dep = int(bar["o_depth"][0])
            for od in pending:
                if od["side"] == "buy":
                    notional = int(od["notional_quote_units"])
                    if notional < 1000000 or notional > cash:
                        fills.append((od, "rejected", "cash/min")); rejected += 1; continue
                    price, q, _ = buy_fill(notional, op, dep)
                    if price * 10000 > pending_close * 10100:
                        fills.append((od, "rejected", "max_slippage")); rejected += 1; continue
                    if q == 0:
                        fills.append((od, "rejected", "zero_amount")); rejected += 1; continue
                    cash -= notional
                    qty += q
                    cost += notional
                    trades += 1
                    if trip_spent == 0:
                        open_seq = i - 1
                    trip_spent += notional
                    fills.append((od, "filled", ""))
                else:
                    q = int(od["qty"])
                    if q > qty or q <= 0:
                        fills.append((od, "rejected", "insufficient_position")); rejected += 1; continue
                    price, proceeds = sell_fill(q, op, dep)
                    if price * 10000 < pending_close * 9900:
                        fills.append((od, "rejected", "max_slippage")); rejected += 1; continue
                    cash += proceeds
                    was_open = (qty - q == 0)
                    cost = cost * (qty - q) // qty if qty else 0
                    qty -= q
                    trades += 1
                    trip_got += proceeds
                    if was_open and trip_spent > 0:
                        roundtrips.append((open_seq, i - 1, (trip_got - trip_spent) / 1e6))
                        trip_spent = 0
                        trip_got = 0
                    fills.append((od, "filled", ""))
            pending = []
        # 2. Bar closes; build account + batch.
        close = int(bar["c"])
        equity = cash + value(qty, close)
        peak_eq = max(peak_eq, equity)
        dd = (peak_eq - equity) / peak_eq if peak_eq else 0.0
        max_dd = max(max_dd, dd)
        equity_curve.append(equity)
        positions = [{"symbol": "CBBTC", "qty": str(qty), "cost_quote_units": str(cost)}] if qty > 0 else []
        batch = {"type": "batch", "seq": i, "t": bar["t"], "bars": [bar],
                 "fills": [{"client_id": od.get("client_id", "?"), "symbol": "CBBTC",
                            "side": od["side"], "status": st, "reason": None if st == "filled" else rs,
                            "decided_bar": bar["t"] - 60000, "fill_bar": bar["t"],
                            "price": "0", "qty": "0", "notional_quote_units": "0",
                            "fee_quote_units": "0"} for od, st, rs in fills],
                 "account": {"cash_quote_units": str(cash), "positions": positions,
                             "equity_quote_units": str(equity)}}
        proc.stdin.write(json.dumps(batch) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        if not line:
            print(f"[{label}] BOT DIED at batch {i}")
            break
        reply = json.loads(line)
        assert reply.get("type") == "reply" and reply.get("seq") == i, f"bad reply {reply}"
        pending = reply.get("orders") or []
        pending_close = close
    # Orders decided on the last batch are rejected (after_end): drop them.
    # Flatten leftover position at the last close vs c_depth.
    if qty > 0:
        _, proc_amt = sell_fill(qty, int(bars[-1]["c"]), int(bars[-1]["c_depth"][0]))
        cash += proc_amt
        if trip_spent > 0:
            roundtrips.append((open_seq, n - 1, (trip_got + proc_amt - trip_spent) / 1e6))
        qty = 0
        cost = 0
    proc.stdin.write(json.dumps({"type": "done", "seq": n, "reason": "end_of_data",
                                 "account": {"cash_quote_units": str(cash), "positions": [],
                                             "equity_quote_units": str(cash)}}) + "\n")
    proc.stdin.flush()
    proc.wait(timeout=30)
    pnl = (cash - CAPITAL) / 1e6
    return {"label": label, "pnl": pnl, "trades": trades, "rejected": rejected,
            "max_dd_pct": max_dd * 100, "final_equity": cash / 1e6,
            "roundtrips": roundtrips}


def determinism_check(bars, first_close_ms):
    """Run main.py twice on identical input; compare stdout byte-for-byte."""
    hello = {"type": "hello", "protocol": "agent-fun/bars-replay/v1", "seed": "42",
             "symbols": [{"symbol": "CBBTC", "mint": "cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij",
                          "price_scale": 5, "qty_scale": 8}],
             "capital": {"quote": "USDC", "quote_scale": 6, "quote_units": str(CAPITAL)},
             "bar_interval": "1m", "first_close_ms": first_close_ms,
             "caps": {"max_open_positions": 1, "max_orders_per_bar": 16,
                      "max_weight_bps": 10000, "shorts": False, "leverage": False},
             "fees": {"fee_bps": 4, "slippage_bps": 2, "min_notional_quote_units": "1000000"},
             "latency_bars": 1}
    lines = [json.dumps(hello)]
    for i, bar in enumerate(bars):
        lines.append(json.dumps({"type": "batch", "seq": i, "t": bar["t"], "bars": [bar],
                                 "fills": [], "account": {"cash_quote_units": str(CAPITAL),
                                                          "positions": [],
                                                          "equity_quote_units": str(CAPITAL)}}))
    lines.append(json.dumps({"type": "done", "seq": len(bars), "reason": "end_of_data",
                             "account": {"cash_quote_units": str(CAPITAL), "positions": [],
                                         "equity_quote_units": str(CAPITAL)}}))
    blob = "\n".join(lines) + "\n"
    outs = []
    for _ in range(2):
        p = subprocess.run([sys.executable, MAIN], input=blob, capture_output=True, text=True, timeout=120)
        outs.append(p.stdout.encode())
    return outs[0] == outs[1], len(outs[0]), len(outs[1])


def main():
    dev = load_dev_bars()
    results = []
    results.append(run_sim(dev, DEV_FIRST_CLOSE_MS, "dev (DP schedule)"))
    results.append(run_sim(dev, DEV_FIRST_CLOSE_MS + 60000, "causal on dev bars"))
    results.append(run_sim(synth_bars("flat"), 1800000000000, "synthetic flat"))
    results.append(run_sim(synth_bars("crash"), 1800000000000, "synthetic crash -2%"))
    results.append(run_sim(synth_bars("rally"), 1800000000000, "synthetic rally +2%"))
    print(f"{'scenario':<24} {'net PnL':>10} {'trades':>7} {'rejected':>9} {'max DD':>8} {'final eq':>10}")
    for r in results:
        print(f"{r['label']:<24} ${r['pnl']:>9.2f} {r['trades']:>7} {r['rejected']:>9} {r['max_dd_pct']:>7.2f}% ${r['final_equity']:>9.2f}")
    print("\nround trips (causal on dev bars): entry_seq -> exit_seq : pnl $")
    for (es, xs, p) in results[1]["roundtrips"]:
        print(f"  bar {es:>4} -> {xs:>4} : ${p:+.2f}")
    same, l1, l2 = determinism_check(dev, DEV_FIRST_CLOSE_MS)
    print(f"determinism (dev input, 2 runs): {'IDENTICAL' if same else 'DIFFERENT'} ({l1} vs {l2} bytes)")


if __name__ == "__main__":
    main()
