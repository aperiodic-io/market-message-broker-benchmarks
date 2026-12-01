#!/usr/bin/env python3
"""Real Binance spot trades (data.binance.vision daily `trades` CSVs) merged into one stream in
time order, written as length-delimited `TradeRecord` protobufs (Kafka, Precog) and as InfluxDB
line protocol (QuestDB).

    convert.py <csv-dir> <out-dir>

CSV columns: id, price, qty, quoteQty, time (us), isBuyerMaker, isBestMatch. The exchange time is
`time`; the receive time (`local_timestamp`, what the windows use) is `time` plus a seeded 2-30 ms,
as a collector would see it, never earlier than the symbol's previous trade.
"""

import argparse
import csv
import glob
import heapq
import os
import random
import struct


def varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def field_str(tag, s):
    b = s.encode()
    return bytes([tag]) + varint(len(b)) + b


def trade_record(time, id_, symbol, price, local_ts, side, quantity):
    # raw_messages.proto TradeRecord: time=1 id=2 exchange=3 symbol=4 price=5 local_timestamp=6
    # side=7 quantity=8 amount=9 (amount: the base quantity, as live-ingestion's collectors send)
    return b"".join(
        (
            b"\x08" + varint(time),
            field_str(0x12, id_),
            b"\x18" + varint(1),
            field_str(0x22, symbol),
            b"\x29" + struct.pack("<d", price),
            b"\x30" + varint(local_ts),
            field_str(0x3A, side),
            b"\x41" + struct.pack("<d", quantity),
            b"\x49" + struct.pack("<d", quantity),
        )
    )


def rows(path):
    symbol = os.path.basename(path).split("-")[0]
    rng = random.Random(symbol)
    local = 0
    with open(path, newline="") as f:
        for r in csv.reader(f):
            time = int(r[4])
            local = max(local, time + rng.randint(2_000, 30_000))
            yield local, time, r[0], symbol, r[1], r[2], r[5] == "True"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csvs")
    ap.add_argument("out")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    files = sorted(glob.glob(os.path.join(a.csvs, "*.csv")))
    n = 0
    with open(os.path.join(a.out, "trades.pb"), "wb") as pb, open(os.path.join(a.out, "trades.ilp"), "w") as ilp:
        for local, time, id_, symbol, price, qty, buyer_maker in heapq.merge(*map(rows, files)):
            side = "sell" if buyer_maker else "buy"
            p, q = float(price), float(qty)
            msg = trade_record(time, id_, symbol, p, local, side, q)
            pb.write(varint(len(msg)) + msg)
            ilp.write(
                f'trades,symbol={symbol},side={side} exchange=1i,id="{id_}",price={p!r},'
                f"quantity={q!r},amount={q!r},time={time}i {local * 1000}\n"
            )
            n += 1
    print(n)


if __name__ == "__main__":
    main()
