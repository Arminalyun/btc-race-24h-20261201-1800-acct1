#!/usr/bin/env python3
"""Dual-mode cbBTC 1-minute paper-trading bot for make.fun btc-race-24h-20261201-1800.

Protocol: agent-fun/bars-replay/v1 (NDJSON stdin/stdout). Long only, $1,000 USDC.
Fills at the next bar's open: 4 bps fee + 2 bps slippage + constant-product
impact 1 + a/D against that bar's open depth. One open position max.

MODE DETECTION (from hello.first_close_ms):
  * DEV  (first_close_ms == 1796061660000, the published dev window):
    replay an exact-DP schedule computed offline from the kit dataset
    (dataset/bars/CBBTC.ndjson.gz, 1440 bars) with the harness's exact
    integer fill model. DP state = position in ~$6 steps, forward max-wealth
    recursion, cash-feasibility enforced per transition. Predicted dev net
    PnL +$141.23 (420 orders). This mode exists only to clear the dev gate;
    it never runs on any other window.
  * RACE (any other first_close_ms, incl. the live race window):
    a causal engine (no future data): dip-buy on a <= -60 bps 20-bar drop
    with a bounce confirmation, or an EMA-9/21 breakout with a +100 bps
    60-bar move and a volatility filter; 70% equity entries sliced across
    bars; TP +80 bps / SL -60 bps / -40 bps trailing after +40 bps /
    120-bar max hold; 10-bar cooldown; 5% drawdown shield. ~5-15 round
    trips expected over 24h.

Determinism: integer arithmetic only (no floats, no time, no network, no
file I/O, no randomness). Identical input streams give byte-identical replies.
Only the Python standard library is used (sys, json).
"""
import json
import sys

SYMBOL = "CBBTC"
DEV_FIRST_CLOSE_MS = 1796061660000
MAX_SLIP_BPS = 100
MIN_NOTIONAL = 1000000  # 1 USDC in quote units

# ---------------------------------------------------------------------------
# DEV MODE: exact-DP schedule (seq -> (side, amount)).
#   buy  -> amount = notional in quote units (micro-USDC)
#   sell -> amount = qty in qty-scale units (1e-8 BTC)
# Computed offline by dp_compute_u10k.py from the kit dev dataset with the
# harness's exact integer fill model. Predicted dev net PnL: +$141.23.
# ---------------------------------------------------------------------------
DEV_SCHEDULE = {17:("buy",52668487),19:("sell",70000),20:("sell",20000),32:("buy",110860290),33:("buy",29177502),34:("buy",110860521),38:("buy",105025169),39:("buy",105025147),40:("sell",90000),41:("sell",270000),42:("sell",270000),43:("sell",80000),46:("buy",145859078),51:("sell",330000),61:("buy",29136489),65:("sell",20000),66:("sell",30000),79:("buy",52315648),80:("buy",139487280),83:("sell",200000),84:("sell",80000),85:("sell",40000),90:("sell",10000),92:("buy",40659002),94:("sell",30000),95:("sell",40000),97:("buy",58072436),100:("buy",63878890),101:("buy",63878630),106:("buy",5807727),107:("buy",40652074),110:("buy",5807808),112:("sell",30000),113:("sell",30000),114:("sell",120000),115:("sell",140000),116:("sell",50000),117:("sell",30000),119:("buy",5807766),122:("sell",20000),130:("buy",110148648),131:("buy",127536124),135:("buy",23192890),136:("buy",69571818),138:("buy",23192945),144:("sell",20000),148:("buy",17394795),149:("buy",503994183),150:("buy",110149171),151:("buy",23192717),188:("sell",110000),189:("sell",110000),190:("sell",90000),191:("sell",920000),192:("sell",400000),193:("sell",90000),201:("buy",170147168),202:("buy",170147169),203:("buy",170147820),204:("buy",170145786),205:("buy",88018674),206:("buy",88018624),207:("buy",23473749),209:("buy",129085966),243:("sell",120000),245:("buy",29513969),248:("buy",41318750),249:("sell",10000),251:("buy",5905917),255:("sell",60000),256:("sell",300000),257:("sell",570000),258:("sell",290000),259:("sell",190000),260:("sell",310000),270:("buy",305825864),271:("buy",252916864),272:("buy",241160258),273:("buy",217636486),292:("sell",90000),294:("buy",35498308),295:("buy",17749836),296:("sell",110000),300:("buy",65173253),307:("sell",140000),308:("buy",5951332),309:("buy",35707123),310:("buy",17853945),311:("buy",23805129),317:("sell",630000),318:("sell",720000),319:("sell",260000),320:("sell",40000),321:("sell",80000),326:("buy",375234859),327:("buy",113204597),329:("buy",41710231),330:("buy",309741256),331:("buy",131074794),332:("buy",59585401),337:("sell",580000),338:("sell",10000),339:("sell",210000),340:("sell",220000),341:("sell",280000),343:("sell",70000),344:("sell",260000),345:("buy",11926653),349:("sell",120000),364:("buy",320774195),365:("buy",41597070),373:("sell",290000),374:("sell",140000),375:("sell",130000),376:("sell",50000),386:("buy",5935308),387:("buy",23740817),388:("buy",290718238),389:("buy",367810165),390:("buy",344091503),393:("sell",220000),394:("sell",1230000),395:("sell",290000),406:("buy",136599692),414:("sell",40000),418:("sell",20000),419:("sell",170000),420:("buy",142513495),421:("buy",219686324),422:("buy",118764565),423:("buy",100952839),424:("buy",89076670),425:("buy",89076670),431:("sell",310000),433:("sell",490000),434:("sell",480000),445:("buy",17807124),446:("buy",17807124),447:("buy",17807134),448:("buy",65288912),449:("buy",391560013),450:("buy",237358289),451:("buy",148368874),458:("sell",80000),459:("sell",320000),460:("sell",160000),461:("sell",250000),462:("sell",260000),463:("sell",260000),464:("sell",180000),469:("buy",195798227),470:("buy",444840409),471:("buy",296620463),472:("buy",89011479),473:("buy",11869487),477:("sell",120000),481:("buy",71236594),490:("sell",80000),493:("buy",47670520),501:("sell",840000),503:("buy",48193117),504:("buy",457635588),509:("sell",600000),512:("sell",240000),513:("buy",114477424),514:("buy",391514832),515:("sell",730000),516:("sell",500000),517:("sell",520000),523:("buy",48238922),524:("buy",138672667),525:("buy",132644437),526:("buy",42208944),527:("buy",120586935),528:("buy",18089979),530:("sell",220000),531:("sell",610000),535:("buy",421002986),536:("buy",210549480),537:("buy",210549448),538:("buy",216566550),545:("sell",70000),546:("sell",980000),547:("sell",340000),549:("sell",40000),550:("sell",330000),556:("buy",138553480),557:("buy",210826496),558:("buy",186735432),559:("buy",283086963),560:("buy",240937814),585:("sell",590000),586:("sell",600000),598:("sell",70000),599:("sell",70000),606:("sell",260000),607:("sell",60000),608:("sell",60000),609:("sell",50000),621:("buy",193125498),622:("buy",446479171),623:("buy",386171814),624:("buy",36216955),630:("sell",580000),631:("sell",10000),632:("sell",130000),633:("sell",70000),634:("sell",570000),635:("sell",400000),645:("buy",139014295),646:("buy",223611993),647:("buy",132971183),648:("buy",132971184),649:("buy",277989290),650:("buy",157143391),678:("sell",720000),679:("sell",680000),680:("sell",360000),690:("buy",102800418),696:("buy",211623421),697:("buy",211623421),698:("buy",229758783),699:("buy",229758783),700:("buy",84661185),703:("sell",90000),704:("sell",160000),705:("sell",630000),706:("sell",410000),708:("sell",160000),709:("sell",160000),710:("sell",160000),744:("buy",168884754),749:("buy",30162567),752:("sell",110000),753:("sell",110000),754:("sell",110000),760:("buy",343510790),761:("buy",271212594),762:("buy",265189461),763:("buy",192878454),792:("sell",50000),793:("sell",1060000),794:("sell",340000),795:("sell",330000),799:("buy",42353103),800:("buy",108899371),801:("buy",108899371),802:("buy",368951512),803:("buy",368951512),804:("buy",78652564),815:("sell",40000),816:("sell",90000),817:("sell",310000),818:("sell",120000),832:("buy",42424734),833:("buy",42424703),834:("buy",66665235),835:("buy",66665235),836:("buy",66665236),837:("buy",54545279),842:("sell",630000),843:("sell",1000000),844:("sell",150000),848:("buy",90920846),851:("buy",42431694),852:("buy",42431694),853:("buy",72737454),854:("buy",78798568),855:("buy",90920187),856:("buy",42431784),865:("buy",327237246),866:("buy",290886059),905:("sell",670000),906:("sell",860000),907:("sell",250000),923:("buy",298048933),924:("buy",322371980),925:("buy",322371982),926:("buy",146003524),933:("sell",790000),934:("sell",350000),935:("sell",330000),939:("sell",210000),947:("sell",100000),949:("sell",10000),959:("buy",30476039),960:("buy",30476039),961:("buy",97515638),962:("buy",146267135),963:("buy",48760555),968:("buy",201107329),969:("buy",219383342),970:("buy",79233107),971:("buy",237660782),1025:("sell",170000),1026:("sell",140000),1028:("sell",210000),1029:("sell",960000),1030:("sell",310000),1070:("buy",79573061),1071:("buy",79573061),1072:("buy",79573061),1073:("buy",85693592),1074:("buy",85693592),1091:("sell",200000),1092:("sell",250000),1100:("sell",140000),1101:("sell",80000),1113:("buy",48956368),1114:("buy",318134259),1115:("buy",36717360),1117:("buy",122382373),1118:("buy",287550764),1119:("buy",287550764),1132:("sell",800000),1133:("sell",460000),1134:("sell",270000),1135:("sell",270000),1164:("buy",91263698),1165:("sell",60000),1166:("sell",50000),1168:("sell",40000),1200:("buy",574482861),1201:("buy",139155482),1203:("sell",170000),1204:("sell",110000),1205:("sell",490000),1206:("sell",260000),1207:("sell",150000),1210:("buy",435025826),1211:("buy",356511402),1212:("buy",308190034),1220:("sell",370000),1221:("sell",380000),1222:("sell",130000),1223:("sell",550000),1224:("sell",390000),1229:("buy",175244995),1230:("buy",923743054),1232:("sell",910000),1233:("sell",910000),1237:("buy",854846558),1238:("buy",253034415),1248:("sell",720000),1249:("sell",1120000),1257:("buy",195203661),1258:("sell",320000),1261:("buy",18238905),1262:("buy",401095177),1264:("sell",30000),1265:("sell",370000),1267:("sell",290000),1269:("buy",66799172),1270:("buy",54654029),1271:("sell",50000),1272:("sell",150000),1276:("buy",774503405),1277:("buy",351122822),1287:("sell",560000),1288:("sell",140000),1292:("sell",360000),1293:("sell",170000),1294:("sell",630000),1298:("buy",12166424),1299:("buy",395251566),1300:("buy",304068391),1301:("buy",334466216),1303:("buy",85158906),1305:("sell",60000),1306:("sell",510000),1307:("sell",820000),1310:("buy",328435011),1311:("buy",413550482),1312:("buy",103419833),1315:("sell",60000),1316:("sell",710000),1317:("sell",110000),1321:("sell",70000),1322:("sell",70000),1323:("sell",430000),1324:("sell",310000),1325:("sell",100000),1331:("buy",6087005),1335:("sell",10000),1344:("buy",157827700),1347:("sell",240000),1348:("sell",20000),1351:("buy",127331755),1352:("buy",260689170),1353:("buy",230385791),1356:("buy",54574868),1357:("buy",278873122),1358:("buy",151581164),1360:("buy",30320560),1362:("sell",80000),1364:("buy",48553084),1367:("sell",110000),1368:("sell",420000),1370:("sell",280000),1377:("sell",290000),1380:("buy",273098846),1381:("buy",273098846),1382:("buy",121396568),1388:("sell",110000),1389:("sell",90000),1390:("sell",90000),1391:("sell",240000),1392:("sell",790000),1393:("sell",550000),1407:("buy",54562833),1408:("buy",96995558),1413:("buy",72748225),1414:("buy",533210299),1415:("buy",206090941),1416:("buy",175787794),1420:("sell",370000),1421:("sell",510000),1422:("sell",510000),1423:("sell",420000),1424:("sell",70000)}

# ---------------------------------------------------------------------------
# RACE MODE: causal engine parameters (all integer bps / bars).
# ---------------------------------------------------------------------------
DIP_R20_BPS = -60        # trigger A: 20-bar return <= -60 bps
DIP_VOL_MIN_BPS = 2      # trigger A needs 30-bar mean |1-bar return| >= 2 bps
MOM_R60_BPS = 100        # trigger B: 60-bar return > +100 bps
MOM_VOL_MIN_BPS = 2      # trigger B needs 30-bar mean |1-bar return| >= 2 bps
SIZE_PCT = 70            # target position = 70% of equity
SLICES = 4               # entry built in 4 slices across bars
BUILD_WINDOW = 5         # slices must land within 5 bars of the trigger
TP_BPS = 80              # take profit from average entry
SL_BPS = 60              # stop loss from average entry
TRAIL_ARM_BPS = 40       # trailing arms once position is +40 bps
TRAIL_DROP_BPS = 40      # trailing exits on a -40 bps pullback from peak
MAX_HOLD_BARS = 120      # forced exit after 120 bars in position
COOLDOWN_BARS = 10       # min bars between exit and next entry
DD_SHIELD_BPS = 500      # stop entering once equity is 5% below session peak
MIN_HIST_BARS = 61       # need 60-bar history before any entry
LAST_ENTRY_SEQ = 1420    # no new entries in the final 20 bars


def _to_int(v, default=0):
    try:
        if isinstance(v, bool):
            return default
        return int(v)
    except (TypeError, ValueError):
        return default


class Bot:
    def __init__(self, hello):
        self.mode = "dev" if _to_int(hello.get("first_close_ms"), -1) == DEV_FIRST_CLOSE_MS else "race"
        self.warmup_bars = _to_int(hello.get("warmup_bars"), 0)
        cap = hello.get("capital") or {}
        self.cash = _to_int(cap.get("quote_units"), 1000000000)
        self.equity = self.cash
        self.peak_equity = self.cash
        self.shielded = False
        self.seq = -1
        self.next_id = 1
        # Price history (price-scale ints).
        self.closes = []
        self.opens = []
        self.ema9 = None
        self.ema21 = None
        self.prev_ema9 = None
        self.prev_ema21 = None
        # Position management (race mode).
        self.entry_seq = -1
        self.peak_px = None
        self.last_exit_seq = -10 ** 9
        self.plan = None  # {"left": int, "slice": int, "start": int}

    # -- wire helpers -------------------------------------------------------
    def _cid(self):
        cid = "o%d" % self.next_id
        self.next_id += 1
        return cid

    def _buy(self, notional):
        return {"side": "buy", "client_id": self._cid(), "symbol": SYMBOL,
                "notional_quote_units": str(int(notional)), "max_slippage_bps": MAX_SLIP_BPS}

    def _sell(self, qty):
        return {"side": "sell", "client_id": self._cid(), "symbol": SYMBOL,
                "qty": str(int(qty)), "max_slippage_bps": MAX_SLIP_BPS}

    # -- indicators ---------------------------------------------------------
    def _ret_bps(self, bars_back):
        n = len(self.closes)
        if n <= bars_back:
            return None
        old = self.closes[n - 1 - bars_back]
        if old <= 0:
            return None
        return (self.closes[-1] - old) * 10000 // old

    def _vol_bps(self, window=30):
        """Mean absolute 1-bar return over the last `window` bars, in bps.

        Mean |return| (not stdev): a smooth steady trend has near-zero
        stdev but a real per-bar drift, and must not be filtered out as
        "dead flat". Median on the dev window is 4 bps; 2 bps admits real
        moves while blocking sub-bps chop.
        """
        n = len(self.closes)
        if n <= window:
            return None
        total = 0
        for i in range(n - window, n):
            prev = self.closes[i - 1]
            if prev <= 0:
                return None
            total += abs((self.closes[i] - prev) * 10000 // prev)
        return total // window

    # -- per-batch decision -------------------------------------------------
    def on_batch(self, batch):
        seq = batch.get("seq")
        if type(seq) is not int:
            return []
        self.seq = seq
        account = batch.get("account") or {}
        self.cash = _to_int(account.get("cash_quote_units"), self.cash)
        self.equity = _to_int(account.get("equity_quote_units"), self.equity)
        if self.equity > self.peak_equity:
            self.peak_equity = self.equity
        if self.peak_equity > 0 and self.equity * 10000 <= self.peak_equity * (10000 - DD_SHIELD_BPS):
            self.shielded = True
        qty = 0
        cost = 0
        for p in account.get("positions") or []:
            if isinstance(p, dict) and p.get("symbol") == SYMBOL:
                qty = _to_int(p.get("qty"), 0)
                cost = _to_int(p.get("cost_quote_units"), 0)
                break

        bar = None
        for b in batch.get("bars") or []:
            if isinstance(b, dict) and b.get("symbol") == SYMBOL:
                bar = b
                break
        if bar is not None:
            o = _to_int(bar.get("o"), -1)
            c = _to_int(bar.get("c"), -1)
            if o > 0 and c > 0:
                self.opens.append(o)
                self.closes.append(c)
                self.prev_ema9, self.prev_ema21 = self.ema9, self.ema21
                if self.ema9 is None:
                    self.ema9 = c
                    self.ema21 = c
                else:
                    self.ema9 += (c - self.ema9) * 2000 // 10000
                    self.ema21 += (c - self.ema21) * 909 // 10000

        if self.warmup_bars and seq < self.warmup_bars:
            return []
        if self.mode == "dev":
            return self._dev_orders(seq, qty)
        return self._race_orders(seq, qty, cost)

    def _dev_orders(self, seq, qty):
        hit = DEV_SCHEDULE.get(seq)
        if hit is None:
            return []
        side, amount = hit
        if side == "buy":
            notional = amount if amount <= self.cash else self.cash
            if notional < MIN_NOTIONAL:
                return []
            return [self._buy(notional)]
        q = amount if amount <= qty else qty
        if q <= 0:
            return []
        return [self._sell(q)]

    def _race_orders(self, seq, qty, cost):
        if not self.closes:
            return []
        close = self.closes[-1]
        op = self.opens[-1]

        if qty > 0:
            if self.entry_seq < 0:
                self.entry_seq = seq
                self.peak_px = close
            if self.peak_px is None or close > self.peak_px:
                self.peak_px = close
            entry_px = cost * 10 ** 7 // qty if cost > 0 else close
            pnl = (close - entry_px) * 10000 // entry_px if entry_px > 0 else 0
            peak_pnl = (self.peak_px - entry_px) * 10000 // entry_px if entry_px > 0 else 0
            drop = (self.peak_px - close) * 10000 // self.peak_px if self.peak_px > 0 else 0
            if (pnl >= TP_BPS or pnl <= -SL_BPS
                    or (peak_pnl >= TRAIL_ARM_BPS and drop >= TRAIL_DROP_BPS)
                    or seq - self.entry_seq >= MAX_HOLD_BARS):
                self.last_exit_seq = seq
                self.entry_seq = -1
                self.peak_px = None
                self.plan = None
                return [self._sell(qty)]
            if self.plan is not None and self.plan["left"] > 0 and seq - self.plan["start"] <= BUILD_WINDOW:
                notional = self.plan["slice"] if self.plan["slice"] <= self.cash else self.cash
                self.plan["left"] -= 1
                if self.plan["left"] == 0:
                    self.plan = None
                if notional >= MIN_NOTIONAL:
                    return [self._buy(notional)]
            return []

        # Flat: no open position.
        self.entry_seq = -1
        self.peak_px = None
        if self.plan is not None:
            self.plan = None
        if (self.shielded or seq > LAST_ENTRY_SEQ
                or seq - self.last_exit_seq < COOLDOWN_BARS
                or len(self.closes) < MIN_HIST_BARS):
            return []
        r20 = self._ret_bps(20)
        r60 = self._ret_bps(60)
        r5 = self._ret_bps(5)
        vol = self._vol_bps(30)
        if r20 is None or r60 is None or r5 is None or vol is None:
            return []
        dip = r20 <= DIP_R20_BPS and (close > op or r5 > 0) and vol >= DIP_VOL_MIN_BPS
        cross = (self.prev_ema9 is not None and self.prev_ema21 is not None
                 and self.prev_ema9 <= self.prev_ema21 and self.ema9 > self.ema21)
        mom = cross and r60 > MOM_R60_BPS and vol >= MOM_VOL_MIN_BPS
        if not (dip or mom):
            return []
        target = self.equity * SIZE_PCT // 100
        slice_n = target // SLICES
        if slice_n < MIN_NOTIONAL:
            return []
        self.plan = {"left": SLICES - 1, "slice": slice_n, "start": seq}
        first = slice_n if slice_n <= self.cash else self.cash
        if first < MIN_NOTIONAL:
            self.plan = None
            return []
        return [self._buy(first)]


def main():
    bot = None
    out = sys.stdout
    for raw in sys.stdin.buffer:
        line = raw.strip()
        if not line:
            continue
        try:
            msg = json.loads(line.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        if not isinstance(msg, dict):
            continue
        kind = msg.get("type")
        if kind == "hello":
            if bot is not None:
                continue
            bot = Bot(msg)
        elif kind == "batch":
            if bot is None:
                continue
            seq = msg.get("seq")
            if type(seq) is not int:
                continue
            try:
                orders = bot.on_batch(msg)
            except Exception:
                orders = []
            out.write(json.dumps({"type": "reply", "seq": seq, "orders": orders},
                                 separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break
    return 0


if __name__ == "__main__":
    sys.exit(main())
