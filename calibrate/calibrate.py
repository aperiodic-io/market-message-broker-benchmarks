#!/usr/bin/env python3
"""Build a market-data profile from public data.

The generator (internal/gen) does not ship any exchange data. It synthesises quotes, L2 updates
and trades from a small JSON profile that this script derives from two public sources:

  * Binance Vision (https://data.binance.vision), USD-M futures:
      - 1-minute klines of every symbol in the universe: per-minute trade counts and the
        open/high/low/close path the synthetic prices follow;
      - the raw trade files of a few "detail" symbols: how trades cluster within a minute and
        within a millisecond (one taker order sweeping several makers), and trade notionals.
  * Tardis.dev free samples (first day of each month, no API key), Binance USD-M futures:
      - `quotes` (best bid/ask updates) and `incremental_book_L2` of the detail symbols:
        quote updates per trade, L2 messages per trade, levels per L2 message, how far from the
        touch levels change, and spreads.

Only the Python standard library is used. Downloads are cached in calibrate/.cache.

    python3 calibrate/calibrate.py --day 2025-10-10 --window 21:05 --minutes 15 \
        --l2-day 2025-10-01 --out profiles/binance-usdm-2025-10-10.json
"""
import argparse
import csv
import gzip
import io
import json
import math
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
import zipfile
from collections import Counter, defaultdict
from datetime import datetime, timezone

VISION = "https://data.binance.vision/data/futures/um/daily"
TARDIS = "https://datasets.tardis.dev/v1/binance-futures"
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, ".cache")

# Candidate universe: the most traded USD-M perpetuals of late 2025. The script keeps the
# --symbols most traded of them on --day (by quote volume).
CANDIDATES = """BTCUSDT ETHUSDT SOLUSDT XRPUSDT DOGEUSDT BNBUSDT ADAUSDT SUIUSDT LINKUSDT AVAXUSDT
LTCUSDT ENAUSDT TRXUSDT DOTUSDT BCHUSDT HBARUSDT NEARUSDT AAVEUSDT UNIUSDT WLDUSDT TAOUSDT
ARBUSDT OPUSDT APTUSDT FILUSDT ETCUSDT TIAUSDT INJUSDT SEIUSDT CRVUSDT LDOUSDT ONDOUSDT
PENGUUSDT TONUSDT XLMUSDT ATOMUSDT ICPUSDT FETUSDT RENDERUSDT JUPUSDT PYTHUSDT WIFUSDT
1000PEPEUSDT 1000SHIBUSDT 1000BONKUSDT 1000FLOKIUSDT FARTCOINUSDT VIRTUALUSDT TRUMPUSDT
HYPEUSDT ASTERUSDT PUMPUSDT WLFIUSDT XPLUSDT ZECUSDT KAITOUSDT EIGENUSDT ORDIUSDT
STRKUSDT GALAUSDT SANDUSDT ALGOUSDT VETUSDT MKRUSDT EOSUSDT JTOUSDT POLUSDT""".split()


def fetch(url, name, retries=6):
    """Download url into the cache as name (once)."""
    path = os.path.join(CACHE, name)
    if os.path.exists(path):
        return path
    os.makedirs(os.path.dirname(path), exist_ok=True)
    delay = 2.0
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "mdbench-calibrate/1"})
            with urllib.request.urlopen(req, timeout=120) as r, open(path + ".part", "wb") as f:
                while True:
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    f.write(chunk)
            os.replace(path + ".part", path)
            return path
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            print(f"  {url}: HTTP {e.code}, retry in {delay:.0f}s", file=sys.stderr)
        except Exception as e:  # network hiccup
            print(f"  {url}: {e}, retry in {delay:.0f}s", file=sys.stderr)
        time.sleep(delay)
        delay *= 2
    return None


def fetch_head(url, name, max_rows):
    """Stream a gzipped CSV and cache only its first max_rows rows (Tardis files are large)."""
    path = os.path.join(CACHE, name)
    if os.path.exists(path):
        return path
    os.makedirs(os.path.dirname(path), exist_ok=True)
    delay = 5.0
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "mdbench-calibrate/1"})
            with urllib.request.urlopen(req, timeout=120) as r:
                text = io.TextIOWrapper(gzip.GzipFile(fileobj=r), encoding="utf-8")
                with gzip.open(path + ".part", "wt") as out:
                    for i, line in enumerate(text):
                        if i > max_rows:
                            break
                        out.write(line)
            os.replace(path + ".part", path)
            return path
        except urllib.error.HTTPError as e:
            print(f"  {url}: HTTP {e.code}, retry in {delay:.0f}s", file=sys.stderr)
            if e.code == 429 and int(e.headers.get("retry-after", "0")) > 3600:
                return None  # this file's free quota is spent; use the other samples
        except Exception as e:
            print(f"  {url}: {e}, retry in {delay:.0f}s", file=sys.stderr)
        time.sleep(delay)
        delay = min(delay * 2, 60)
    return None


def zip_rows(path):
    with zipfile.ZipFile(path) as z:
        with z.open(z.namelist()[0]) as f:
            rows = csv.reader(io.TextIOWrapper(f, encoding="utf-8"))
            for row in rows:
                if row and row[0][:1].isdigit():
                    yield row


def decimals(s):
    s = s.rstrip("0") if "." in s else s
    return len(s.split(".")[1]) if "." in s else 0


def quantiles(xs, qs):
    xs = sorted(xs)
    if not xs:
        return [0 for _ in qs]
    return [xs[min(len(xs) - 1, int(q * len(xs)))] for q in qs]


def klines(sym, day):
    p = fetch(f"{VISION}/klines/{sym}/1m/{sym}-1m-{day}.zip", f"klines/{sym}-1m-{day}.zip")
    if not p:
        return None
    out = []
    for r in zip_rows(p):
        out.append({"t": int(r[0]), "o": r[1], "h": r[2], "l": r[3], "c": r[4],
                    "qv": float(r[7]), "n": int(r[8])})
    return out


def trade_detail(sym, day, t0, t1):
    """Clustering and sizes of the raw trades of one symbol between t0 and t1 (ms)."""
    p = fetch(f"{VISION}/trades/{sym}/{sym}-trades-{day}.zip", f"trades/{sym}-trades-{day}.zip")
    if not p:
        return None
    per_ms = Counter()
    per_sec = Counter()
    notionals = []
    qty_dec = 0
    for r in zip_rows(p):
        # id, price, qty, quote_qty, time, is_buyer_maker
        t = int(r[4])
        if t < t0 or t >= t1:
            continue
        per_ms[t] += 1
        per_sec[t // 1000] += 1
        notionals.append(float(r[3]))
        qty_dec = max(qty_dec, decimals(r[2]))
    if not per_ms:
        return None
    trades = sum(per_ms.values())
    # Taker events (distinct exchange milliseconds) per 100 ms bin: the burst process the
    # generator draws from (fills within an event are modelled separately).
    bins = Counter(t // 100 for t in per_ms)
    ln = [math.log(x) for x in notionals if x > 0]
    fills = Counter(per_ms.values())
    return {
        "symbol": sym,
        "trades": trades,
        "fills_per_event_mean": trades / len(per_ms),
        "fills_hist": {str(k): v for k, v in sorted(fills.items()) if k <= 64},
        "bins": bins,  # removed before the profile is written
        "notional_log_mu": statistics.mean(ln),
        "notional_log_sd": statistics.pstdev(ln),
        "qty_decimals": qty_dec,
    }


def bbo_detail(sym, day):
    """Real-time best bid/offer updates (Binance @bookTicker) per trade of one symbol on one day.

    Binance Vision publishes the USD-M futures bookTicker files for dates up to early 2024 only;
    the ratio of BBO updates to trades on a volatile day of that period stands in for the
    replayed day's.
    """
    bt = fetch(f"{VISION}/bookTicker/{sym}/{sym}-bookTicker-{day}.zip", f"bookticker/{sym}-bookTicker-{day}.zip")
    tr = fetch(f"{VISION}/trades/{sym}/{sym}-trades-{day}.zip", f"trades/{sym}-trades-{day}.zip")
    if not (bt and tr):
        return None
    quotes = 0
    spreads = Counter()
    prices = []
    for r in zip_rows(bt):
        # update_id, best_bid_price, best_bid_qty, best_ask_price, best_ask_qty, transaction_time, event_time
        quotes += 1
        if quotes <= 200000:
            prices.append((float(r[1]), float(r[3])))
    trades = sum(1 for _ in zip_rows(tr))
    bids = sorted({b for b, _ in prices})
    gaps = [round(b - a, 10) for a, b in zip(bids, bids[1:]) if b > a]
    tick = min(gaps) if gaps else 0.01
    for b, a in prices:
        spreads[min(50, max(1, round((a - b) / tick)))] += 1
    return {"symbol": sym, "day": day, "quotes": quotes, "trades": trades, "quotes_per_trade": quotes / max(trades, 1),
            "tick": tick, "spread_ticks_hist": {str(k): v for k, v in sorted(spreads.items())}}


def burst_model(details, t0, t1):
    """Lognormal intensity of taker events per 100 ms bin, and its correlation across symbols.

    Within a minute, events of symbol a in bin i are Poisson with mean m_a * w_ai, where w is
    lognormal with mean 1 and log-sd sigma, and log w of two symbols correlate by rho. By the
    method of moments (which removes the Poisson noise of small counts):
        Var N_a = m_a + m_a^2 (exp(sigma^2) - 1)
        Cov(N_a, N_b) = m_a m_b (exp(rho sigma^2) - 1)
    """
    b0, b1 = t0 // 100, t1 // 100
    minutes = range(t0 // 60000, t1 // 60000)
    sig2s, covs = [], []
    for d in details:
        for m in minutes:
            xs = [d["bins"].get(b, 0) for b in range(m * 600, m * 600 + 600)]
            mu = sum(xs) / 600
            if mu < 1:
                continue
            var = sum((x - mu) ** 2 for x in xs) / 599
            sig2s.append(math.log(max(1e-6, 1 + (var - mu) / mu ** 2)))
    sigma2 = statistics.mean(sig2s) if sig2s else 0.5
    for i, a in enumerate(details):
        for b in details[i + 1:]:
            for m in minutes:
                xa = [a["bins"].get(k, 0) for k in range(m * 600, m * 600 + 600)]
                xb = [b["bins"].get(k, 0) for k in range(m * 600, m * 600 + 600)]
                ma, mb = sum(xa) / 600, sum(xb) / 600
                if ma < 1 or mb < 1:
                    continue
                cov = sum((x - ma) * (y - mb) for x, y in zip(xa, xb)) / 599
                covs.append(math.log(max(1e-6, 1 + cov / (ma * mb))) / sigma2)
    rho = max(0.0, min(1.0, statistics.mean(covs))) if covs else 0.3
    return {"bin_ms": 100, "log_sd": round(math.sqrt(sigma2), 4), "market_corr": round(rho, 4)}


def tardis_detail(sym, day, rows):
    """Quote and L2 behaviour of one symbol from the Tardis free sample of `day`."""
    y, m, d = day.split("-")
    base = f"{TARDIS}/{{}}/{y}/{m}/{d}/{sym}.csv.gz"
    q = fetch_head(base.format("quotes"), f"tardis/{sym}-quotes-{day}.csv.gz", rows)
    l2 = fetch_head(base.format("incremental_book_L2"), f"tardis/{sym}-l2-{day}.csv.gz", rows * 4)
    tr = fetch_head(base.format("trades"), f"tardis/{sym}-trades-{day}.csv.gz", rows)
    if not (q and l2 and tr):
        return None

    def read(path):
        with gzip.open(path, "rt") as f:
            r = csv.reader(f)
            head = next(r)
            for row in r:
                yield dict(zip(head, row))

    # Trades and quotes over the span the L2 sample covers.
    l2_msgs = defaultdict(list)  # exchange timestamp -> rows (one Binance depthUpdate)
    l2_first = l2_last = None
    snapshot_done = False
    for row in read(l2):
        if row["is_snapshot"] == "true":
            if snapshot_done:
                continue
            continue
        snapshot_done = True
        ts = int(row["timestamp"])
        l2_first = ts if l2_first is None else l2_first
        l2_last = ts
        l2_msgs[ts].append((row["side"], float(row["price"]), float(row["amount"])))
    span = (l2_first, l2_last)
    quotes = []
    for row in read(q):
        ts = int(row["timestamp"])
        if span[0] <= ts <= span[1]:
            quotes.append((ts, float(row["bid_price"]), float(row["ask_price"])))
    trades = 0
    for row in read(tr):
        ts = int(row["timestamp"])
        if span[0] <= ts <= span[1]:
            trades += 1
    if not quotes or not trades:
        return None
    # Tick size: the smallest positive gap between bid prices.
    prices = sorted({b for _, b, _ in quotes[:200000]})
    gaps = [round(b - a, 10) for a, b in zip(prices, prices[1:]) if b > a]
    tick = min(gaps) if gaps else 0.01
    spreads = [max(1, round((a - b) / tick)) for _, b, a in quotes]
    # L2: levels per message, and each level's distance from the touch (by the latest quote).
    levels = Counter()
    offsets = Counter()
    deletes = 0
    total = 0
    qi = 0
    bid = ask = None
    for ts in sorted(l2_msgs):
        while qi < len(quotes) and quotes[qi][0] <= ts:
            bid, ask = quotes[qi][1], quotes[qi][2]
            qi += 1
        rows_ = l2_msgs[ts]
        levels[min(len(rows_), 200)] += 1
        for side, price, amount in rows_:
            total += 1
            if amount == 0:
                deletes += 1
            if bid is not None:
                off = (bid - price) / tick if side == "bid" else (price - ask) / tick
                offsets[min(max(0, round(off)), 1000)] += 1
    secs = (span[1] - span[0]) / 1e6
    return {
        "symbol": sym,
        "day": day,
        "seconds": secs,
        "tick": tick,
        "trades": trades,
        "quotes_per_trade": len(quotes) / trades,
        "l2_msgs_per_trade": len(l2_msgs) / trades,
        "l2_msgs_per_sec": len(l2_msgs) / secs,
        "levels_hist": {str(k): v for k, v in sorted(levels.items())},
        "offset_ticks_q": dict(zip(["p10", "p25", "p50", "p75", "p90", "p99"],
                                   quantiles([k for k, v in offsets.items() for _ in range(v)],
                                             [.1, .25, .5, .75, .9, .99]))),
        "offset_hist": {str(k): v for k, v in sorted(offsets.items()) if v >= total * 1e-4},
        "delete_frac": deletes / max(total, 1),
        "spread_ticks_hist": {str(k): v for k, v in sorted(Counter(min(s, 50) for s in spreads).items())},
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--day", default="2025-10-10", help="day of the klines and trades (UTC)")
    ap.add_argument("--window", default="21:05", help="start of the replayed window (UTC HH:MM)")
    ap.add_argument("--minutes", type=int, default=15, help="length of the replayed window")
    ap.add_argument("--warmup-minutes", type=int, default=3, help="minutes kept before the window")
    ap.add_argument("--symbols", type=int, default=50, help="universe size")
    ap.add_argument("--detail", default="BTCUSDT,ETHUSDT,SOLUSDT,DOGEUSDT", help="symbols whose raw data is read")
    ap.add_argument("--book-detail", default="BTCUSDT,ETHUSDT,SOLUSDT,DOGEUSDT", help="symbols whose Tardis quotes and L2 are read")
    ap.add_argument("--bbo-day", default="2024-03-05", help="day of the Binance Vision bookTicker files (volatile, before they stopped)")
    ap.add_argument("--l2-day", default="2025-10-01", help="Tardis free sample day (first of a month)")
    ap.add_argument("--l2-rows", type=int, default=1_500_000, help="rows of each Tardis file read")
    ap.add_argument("--out", default=os.path.join(HERE, "..", "profiles", "binance-usdm-2025-10-10.json"))
    a = ap.parse_args()

    day0 = datetime.strptime(a.day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    hh, mm = map(int, a.window.split(":"))
    w0 = int(day0.timestamp() * 1000) + (hh * 60 + mm) * 60_000
    start = w0 - a.warmup_minutes * 60_000
    end = w0 + a.minutes * 60_000

    print(f"klines of {len(CANDIDATES)} candidates on {a.day}", file=sys.stderr)
    universe = []
    for sym in CANDIDATES:
        k = klines(sym, a.day)
        if not k:
            continue
        universe.append((sum(x["qv"] for x in k), sym, k))
    universe.sort(reverse=True)
    universe = universe[: a.symbols]

    print("trade detail", file=sys.stderr)
    details = [d for d in (trade_detail(s, a.day, start, end) for s in a.detail.split(",")) if d]
    burst = burst_model(details, w0 - a.warmup_minutes * 60_000, end)
    for d in details:
        del d["bins"]
    print("bbo detail", file=sys.stderr)
    bdetails = [d for d in (bbo_detail(s, a.bbo_day) for s in a.book_detail.split(",")) if d]
    print("tardis detail", file=sys.stderr)
    tdetails = [d for d in (tardis_detail(s, a.l2_day, a.l2_rows) for s in a.book_detail.split(",")) if d]

    def mean(key, ds, default):
        vs = [d[key] for d in ds if key in d]
        return statistics.mean(vs) if vs else default

    def merge_hist(key, ds):
        c = Counter()
        for d in ds:
            n = sum(d[key].values())
            for k, v in d[key].items():
                c[k] += v / n
        tot = sum(c.values()) or 1
        return {k: round(v / tot, 6) for k, v in sorted(c.items(), key=lambda kv: int(kv[0]))}

    symbols = []
    for qv, sym, k in universe:
        bars = [x for x in k if start <= x["t"] < end]
        if len(bars) != (end - start) // 60_000:
            continue
        price_dec = max(decimals(x[f]) for x in k for f in "ohlc")
        symbols.append({
            "symbol": sym,
            "price_decimals": price_dec,
            "day_quote_volume": round(qv),
            "day_trades": sum(x["n"] for x in k),
            # per minute: open, high, low, close, trade count
            "bars": [[x["o"], x["h"], x["l"], x["c"], x["n"]] for x in bars],
        })

    profile = {
        "name": os.path.splitext(os.path.basename(a.out))[0],
        "description": (f"Binance USD-M futures, {a.day} {a.window} UTC + {a.minutes} min "
                        f"(after {a.warmup_minutes} min of warm-up), top {len(symbols)} symbols by quote volume"),
        "sources": {
            "klines": f"{VISION}/klines/<SYMBOL>/1m/<SYMBOL>-1m-{a.day}.zip",
            "trades": f"{VISION}/trades/<SYMBOL>/<SYMBOL>-trades-{a.day}.zip ({a.detail})",
            "bbo": f"{VISION}/bookTicker/<SYMBOL>/<SYMBOL>-bookTicker-{a.bbo_day}.zip and trades of the same day ({','.join(d['symbol'] for d in bdetails)})",
            "quotes_l2": f"{TARDIS}/{{quotes,incremental_book_L2,trades}}/{a.l2_day.replace('-', '/')}/<SYMBOL>.csv.gz ({','.join(d['symbol'] for d in tdetails)}, first {a.l2_rows} quote/trade rows)",
        },
        "start_ms": start,
        "warmup_minutes": a.warmup_minutes,
        "minutes": a.minutes,
        "trade_model": {
            "fills_per_event_mean": round(mean("fills_per_event_mean", details, 1.6), 4),
            "fills_hist": merge_hist("fills_hist", details) if details else {"1": 1.0},
            # intensity of taker events per 100 ms: lognormal, correlated across symbols
            "burst": burst,
            "notional_log_mu": round(mean("notional_log_mu", details, 6.0), 4),
            "notional_log_sd": round(mean("notional_log_sd", details, 1.8), 4),
            "detail": details,
        },
        "book_model": {
            # real-time BBO updates (@bookTicker) per trade, Binance Vision
            "quotes_per_trade": round(mean("quotes_per_trade", bdetails, 4.0), 4),
            # L2 diffs come at a cadence (Binance batches depth updates), not per trade; levels
            # per message grow with activity relative to the calibration sample's
            "l2_msgs_per_sec": round(mean("l2_msgs_per_sec", tdetails, 10.0), 3),
            "l2_calib_trades_per_sec": round(statistics.mean([d["trades"] / d["seconds"] for d in tdetails]), 3) if tdetails else 25.0,
            "levels_hist": merge_hist("levels_hist", tdetails) if tdetails else {"5": 1.0},
            "offset_hist": merge_hist("offset_hist", tdetails) if tdetails else {"0": 1.0},
            "delete_frac": round(mean("delete_frac", tdetails, 0.3), 4),
            "spread_ticks_hist": merge_hist("spread_ticks_hist", bdetails or tdetails) if (bdetails or tdetails) else {"1": 1.0},
            "bbo_detail": bdetails,
            "detail": tdetails,
        },
        "symbols": symbols,
    }
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(profile, f, indent=1)
    tot = sum(sum(b[4] for b in s["bars"][a.warmup_minutes:]) for s in symbols)
    print(f"wrote {a.out}: {len(symbols)} symbols, {tot} trades in the window", file=sys.stderr)


if __name__ == "__main__":
    main()
