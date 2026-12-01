#!/usr/bin/env python3
"""Market-data pipelines on real Binance trades: Precog + brrrrr against Redpanda + brrrrr,
Redpanda + Timeplus Proton, and QuestDB. Each stack turns trades into one-minute OHLCV + VWAP bars
per symbol (sql/bars.sql: the same SQL file for brrrrr and Proton; a materialized view for QuestDB).

    bench.py <data-dir> catchup|live|ab|crash [--stacks a,b] [--reps 1] [--rate 20000 --seconds 150]

Every stack's servers get the same two cores: the broker or database's storage on $BROKER_CORE (2),
the engine on $ENGINE_CORE (1); QuestDB, one process, gets both. The producer runs on $LOAD_CORE (3).

- catchup: a day of trades (data/convert.py's trades.pb / trades.ilp) sent as fast as the stack
  takes them while the pipeline runs; time until every trade is stored and every bar is out,
  server CPU seconds, peak memory, and the bars' totals.
- live: `--rate` trades/s for `--seconds`, receive times rewritten to the wall clock; how long after
  its minute closes each bar is out, and the CPU the servers use per second.
- ab: two redundant collectors send every trade (the second 0-5 ms later): do the bars count each
  trade once?
- crash: the engine is killed (SIGKILL) half way through and restarted: are bars lost or doubled?

Results are printed and appended to <data-dir>/results.jsonl.
"""

import argparse
import glob
import json
import os
import random
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request

ENGINE_CORE = os.environ.get("ENGINE_CORE", "1")
BROKER_CORE = os.environ.get("BROKER_CORE", "2")
LOAD_CORE = os.environ.get("LOAD_CORE", "3")
HERE = os.path.dirname(os.path.abspath(__file__))
KAFKA = "localhost:19092"
REDPANDA = "redpandadata/redpanda:v24.2.7"
QUESTDB = "questdb/questdb:latest"
PROTON = "ghcr.io/timeplus-io/proton:latest"
BRRRRR = os.environ.get("BRRRRR", "/home/user/brrrrr/target/release/brrrrr")
PRECOG_NODE = os.environ.get("PRECOG_NODE", "/home/user/precog/target/release/precog-node")
REPLAY = os.path.join(HERE, "producer/target/release/precog-replay")
SQL = os.path.join(HERE, "sql/bars.sql")
PROTO = os.path.join(HERE, "sql/raw_messages.proto")
STACKS = ["precog+brrrrr", "redpanda+brrrrr", "redpanda+proton", "questdb"]

QDB_TABLE = """create table trades (symbol symbol capacity 256, side symbol, exchange long, id varchar,
price double, quantity double, amount double, time long, timestamp timestamp)
timestamp(timestamp) partition by hour wal"""
# QDB_VIEW picks the view's refresh: immediate (QuestDB's default: after every commit), period (only
# minutes that have closed, `REFRESH IMMEDIATE PERIOD (LENGTH 1m)`), every1m (a timer; QuestDB's
# shortest), or none (ingest alone)
QDB_VIEW = os.environ.get("QDB_VIEW", "immediate")
QDB_REFRESH = {"immediate": "", "period": "refresh immediate period (length 1m) ", "every1m": "refresh every 1m "}
QDB_BARS = """create materialized view bars REFRESH as (select timestamp, symbol, first(price) open,
max(price) high, min(price) low, last(price) close, sum(amount) volume, vwap(price, amount) vwap,
count() trades from trades sample by 1m) partition by day"""


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def sh(*cmd, check=True):
    return subprocess.run(cmd, check=check, capture_output=True, text=True).stdout


def docker_rm(*names):
    for n in names:
        sh("docker", "rm", "-f", "-v", n, check=False)


# ---------------------------------------------------------------- resource accounting


def cgroup(name):
    cid = sh("docker", "inspect", "-f", "{{.Id}}", name).strip()
    return next(p for p in glob.glob(f"/sys/fs/cgroup/**/*{cid}*", recursive=True) if os.path.exists(f"{p}/cpu.stat"))


class Usage:
    """CPU seconds and peak memory of containers (cgroup) and processes (/proc)."""

    def __init__(self):
        self.cgroups, self.pids, self.cpu0, self.mem = {}, {}, {}, {}

    def container(self, label, name):
        self.cgroups[label] = cgroup(name)

    def process(self, name, pid):
        self.pids[name] = pid

    def cpu(self):
        out = {}
        for n, cg in self.cgroups.items():
            for line in open(f"{cg}/cpu.stat"):
                if line.startswith("usage_usec"):
                    out[n] = int(line.split()[1]) / 1e6
        for n, pid in self.pids.items():
            try:
                f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
                out[n] = (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
            except OSError:
                pass
        return out

    def start(self):
        self.cpu0 = self.cpu()

    def sample_memory(self):
        for n, cg in self.cgroups.items():
            # anonymous memory (cgroup v2 `anon`, v1 `total_rss`): the page cache of the files a
            # container writes is not its process's memory
            cid = os.path.basename(cg)
            for path, key in ((f"{cg}/memory.stat", "anon "), (f"/sys/fs/cgroup/memory/docker/{cid}/memory.stat", "total_rss ")):
                try:
                    anon = next(int(l.split()[1]) for l in open(path) if l.startswith(key))
                    self.mem[n] = max(self.mem.get(n, 0), anon / 2**20)
                    break
                except (OSError, StopIteration):
                    pass
        for n, pid in self.pids.items():
            try:
                for line in open(f"/proc/{pid}/status"):
                    if line.startswith("VmRSS"):
                        self.mem[n] = max(self.mem.get(n, 0), int(line.split()[1]) / 1024)
            except OSError:
                pass

    def report(self):
        now = self.cpu()
        cpu = {n: round(now[n] - self.cpu0.get(n, 0), 2) for n in now}
        return {"cpu_s": cpu, "cpu_total_s": round(sum(cpu.values()), 2), "mem_mb": {n: round(m) for n, m in self.mem.items()}}


# ---------------------------------------------------------------- Redpanda


def redpanda_up(core=BROKER_CORE):
    docker_rm("mb-redpanda")
    sh("docker", "run", "-d", "--name", "mb-redpanda", "--network", "host", f"--cpuset-cpus={core}", REDPANDA,
       "redpanda", "start", "--smp", "1", "--memory", "2G", "--overprovisioned", "--node-id", "0", "--check=false",
       "--kafka-addr", "PLAINTEXT://0.0.0.0:19092", "--advertise-kafka-addr", f"PLAINTEXT://{KAFKA}",
       "--pandaproxy-addr", "0.0.0.0:18082", "--schema-registry-addr", "0.0.0.0:18081",
       "--rpc-addr", "0.0.0.0:33145", "--advertise-rpc-addr", "localhost:33145")
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": KAFKA})
    for _ in range(600):
        try:
            admin.list_topics(timeout=1)
            break
        except Exception:
            time.sleep(0.1)
    for t in admin.create_topics([NewTopic("bench.trades", 1, 1), NewTopic("bench.bars", 1, 1)]).values():
        t.result()


def varint_at(buf, i):
    v = shift = 0
    while True:
        b = buf[i]
        i += 1
        v |= (b & 0x7F) << shift
        shift += 7
        if b < 0x80:
            return v, i


def varint(n):
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def with_local(m, t):
    """The TradeRecord `m` with field 6 (local_timestamp) set to `t`."""
    i = 0
    while i < len(m):
        key, j = varint_at(m, i)
        wt = key & 7
        if wt == 0:
            _, k = varint_at(m, j)
            if key >> 3 == 6:
                return m[:j] + varint(t) + m[k:]
            i = k
        elif wt == 1:
            i = j + 8
        else:
            n, k = varint_at(m, j)
            i = k + n
    return m


def records(path, limit=None):
    buf, i, n = open(path, "rb").read(), 0, 0
    while i < len(buf) and (limit is None or n < limit):
        size, i = varint_at(buf, i)
        yield buf[i : i + size]
        i += size
        n += 1


def produce_kafka(path, rate=None, limit=None, late_us=0, keep_ts=False):
    """Every record to bench.trades, acks=all. With `rate`, paced, receive time = wall clock."""
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 5, "batch.size": 1 << 20, "acks": "all",
                  "queue.buffering.max.messages": 2_000_000, "enable.idempotence": False,
                  "compression.type": "lz4"})
    t0, n, rng = time.time(), 0, random.Random(1)
    for m in records(path, limit):
        if rate:
            due = t0 + n / rate
            if (wait := due - time.time()) > 0:
                p.poll(0)
                time.sleep(wait)
            t = local_of(m) if keep_ts else int(time.time() * 1e6)
            m = with_local(m, t + (rng.randint(0, late_us) if late_us else 0))
        elif late_us:
            m = with_local(m, local_of(m) + rng.randint(0, late_us))
        while True:
            try:
                p.produce("bench.trades", m)
                break
            except BufferError:
                p.poll(0.01)
        n += 1
    p.flush()
    return n


def local_of(m):
    i = 0
    while i < len(m):
        key, j = varint_at(m, i)
        wt = key & 7
        if wt == 0:
            v, k = varint_at(m, j)
            if key >> 3 == 6:
                return v
            i = k
        elif wt == 1:
            i = j + 8
        else:
            n, k = varint_at(m, j)
            i = k + n


# ---------------------------------------------------------------- Precog


class Precog:
    def __init__(self, core=BROKER_CORE):
        self.dir = tempfile.mkdtemp(prefix="mb-precog-")
        sh(PRECOG_NODE, "init", "--nodes", "1", "--dir", self.dir, "--base-port", "17000", "--segment-mb", "256")
        cfg_path = f"{self.dir}/node-0.json"
        cfg = json.load(open(cfg_path))
        # one copy, as the other single-node stacks; fsync before every ack (the default); dedup on,
        # as live-ingestion's raw streams run it
        cfg.update(target_copies=1, dedup_window_ms=300_000, listen_metrics="127.0.0.1:19465")
        json.dump(cfg, open(cfg_path, "w"))
        self.token = json.load(open(f"{self.dir}/cluster.json"))["token"]
        self.nodes = "tcp://127.0.0.1:17000"
        self.proc = subprocess.Popen(["taskset", "-c", core, PRECOG_NODE, "serve", "--config", cfg_path],
                                     stdout=subprocess.DEVNULL, stderr=open(f"{self.dir}/node.log", "w"))
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", 17000), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("precog-node did not start")

    def produce(self, path, writer="collector-a", rate=None, limit=None, late_us=0, keep_ts=False):
        env = dict(os.environ)
        if keep_ts:
            env["KEEP_TS"] = "1"
        if rate:
            env["RATE"] = str(rate)
        if limit:
            env["LIMIT"] = str(limit)
        if late_us:
            env["LATE_US"] = str(late_us)
        out = subprocess.run(["taskset", "-c", LOAD_CORE, REPLAY, path, "bench.trades", writer, self.token, self.nodes],
                             env=env, check=True, capture_output=True, text=True)
        return int(out.stdout.strip())

    def stop(self):
        self.proc.terminate()
        self.proc.wait()
        shutil.rmtree(self.dir, ignore_errors=True)


# ---------------------------------------------------------------- brrrrr


class Brrrrr:
    def __init__(self, precog=None, ck=None):
        self.ck = ck or tempfile.mkdtemp(prefix="mb-ck-")
        self.precog = precog
        self.proc = None

    def start_when_stream(self, limit=60):
        """Started once the producer's first batch is in, as a pipeline joins a running feed:
        brrrrr refuses a Precog stream with no writer log yet, and a Kafka source that held nothing
        at the start would have it withhold the windows before the start as partial."""
        t0 = time.time()
        while time.time() - t0 < limit:
            self.start()
            time.sleep(1)
            if self.proc.poll() is None:
                return
        raise RuntimeError("brrrrr never started")

    def start(self):
        args = ["taskset", "-c", ENGINE_CORE, BRRRRR, "run", SQL, "--proto", PROTO, "--checkpoints", f"file://{self.ck}",
                "--brokers", KAFKA, "--metrics", "127.0.0.1:19464", "--partial-windows",
                "--max-drift", "1"]  # the aligned watermark, as production runs it (ADR-0006)
        if self.precog:
            args += ["--precog", self.precog.nodes, "--precog-token", self.precog.token]
        self.proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=open(f"{self.ck}.log", "a"))

    def kill(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait()


# ---------------------------------------------------------------- Timeplus Proton


def proton_sql(sql):
    out = subprocess.run(["docker", "exec", "-i", "mb-proton", "proton-client", "--multiquery"], input=sql,
                         capture_output=True, text=True)
    if out.returncode:
        raise RuntimeError(out.stderr[-800:])
    return out.stdout


def proton_up():
    docker_rm("mb-proton")
    sh("docker", "run", "-d", "--name", "mb-proton", "--network", "host", f"--cpuset-cpus={ENGINE_CORE}",
       "--memory=4g", PROTON)
    for _ in range(300):
        try:
            if urllib.request.urlopen("http://localhost:8123/?query=select%201", timeout=1).read().strip() == b"1":
                break
        except OSError:
            time.sleep(0.2)
    proto = open(PROTO).read().replace("'", "\\'")
    proton_sql(f"CREATE FORMAT SCHEMA raw_messages AS '{proto}' TYPE Protobuf")


def proton_pipeline():
    proton_sql(open(os.path.join(HERE, "sql/bars-proton.sql")).read())


# ---------------------------------------------------------------- QuestDB


def qdb(sql, timeout=600):
    url = "http://localhost:9000/exec?" + urllib.parse.urlencode({"query": sql})
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            d = json.load(r)
    except urllib.error.HTTPError as e:
        d = json.load(e)
    if "error" in d:
        raise RuntimeError(f"{sql[:60]}...: {d['error']}")
    return d


def qdb_scalar(sql):
    try:
        ds = qdb(sql)["dataset"]
        return ds[0][0] if ds and ds[0][0] is not None else 0
    except (RuntimeError, OSError):
        return 0


def questdb_up(dedup=False):
    docker_rm("mb-qdb")
    # QDBCFG_<KEY>=v sets QuestDB's QDB_<KEY>=v: server settings to try
    cfg = [f"-eQDB_{k[7:]}={v}" for k, v in os.environ.items() if k.startswith("QDBCFG_")]
    sh("docker", "run", "-d", "--name", "mb-qdb", "--network", "host", f"--cpuset-cpus={ENGINE_CORE},{BROKER_CORE}",
       "--memory=8g", *cfg, QUESTDB)
    for _ in range(600):
        try:
            qdb("select 1")
            break
        except (OSError, RuntimeError):
            time.sleep(0.1)
    qdb(QDB_TABLE + (" dedup upsert keys(timestamp, symbol, id)" if dedup else ""))
    if QDB_VIEW != "none":
        qdb(QDB_BARS.replace("REFRESH ", QDB_REFRESH[QDB_VIEW]))


def send_ilp(path, rate=None, limit=None, late_us=0, keep_ts=False):
    """The ILP lines over TCP; with `rate`, paced and stamped with the wall clock."""
    n, rng = 0, random.Random(2)
    with socket.create_connection(("localhost", 9009)) as s:
        if not rate and not limit and not late_us:
            with open(path, "rb") as f:
                while chunk := f.read(1 << 22):
                    s.sendall(chunk)
            return sum(1 for _ in open(path, "rb"))
        t0, out, sent = time.time(), [], 0.0
        for line in open(path):
            if limit and n >= limit:
                break
            body, ts = line.rsplit(" ", 1)
            if rate:
                due = t0 + n / rate
                if (wait := due - time.time()) > 0:
                    if time.time() - sent >= 0.005:  # batched as the other producers (5 ms)
                        s.sendall("".join(out).encode())
                        out, sent = [], time.time()
                    time.sleep(wait)
                ts = int(ts) if keep_ts else int(time.time() * 1e9)
            else:
                ts = int(ts)
            if late_us:
                ts += rng.randint(0, late_us) * 1000
            out.append(f"{body} {ts}\n")
            n += 1
            if len(out) >= 10_000:
                s.sendall("".join(out).encode())
                out = []
        s.sendall("".join(out).encode())
    return n


# ---------------------------------------------------------------- outputs


class Bars:
    """Every bar on Kafka's bench.bars as it arrives, with its arrival time."""

    def __init__(self):
        from confluent_kafka import Consumer

        self.c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"mb-{time.time_ns()}",
                           "auto.offset.reset": "earliest", "fetch.wait.max.ms": 10})
        self.c.subscribe(["bench.bars"])
        self.rows, self.stop = [], False
        self.t = threading.Thread(target=self.run, daemon=True)
        self.t.start()

    def run(self):
        while not self.stop:
            for m in self.c.consume(10_000, timeout=0.05):
                if m.error() is None and m.value():
                    self.rows.append((time.time(), json.loads(m.value())))

    def last_arrival(self):
        return self.rows[-1][0] if self.rows else None

    def close(self):
        self.stop = True
        self.t.join()
        self.c.close()

    def bars(self):
        return [r for _, r in self.rows]


def summarize(bars):
    keys = [(b["symbol"], int(b["time"])) for b in bars]
    return {"bars": len(bars), "distinct_bars": len(set(keys)), "sum_trades": int(sum(int(b["trades"]) for b in bars)),
            "sum_volume": round(sum(float(b["volume"]) for b in bars), 3)}


def qdb_summary():
    d = qdb("select count(), sum(trades), round(sum(volume), 3) from bars where timestamp < (select max(timestamp) from bars)")
    c, t, v = d["dataset"][0]
    return {"bars": c, "distinct_bars": c, "sum_trades": t, "sum_volume": v}


def wait_quiet(arrival, quiet=5.0, limit=1800):
    """Until no new bar for `quiet` s; the time of the last."""
    t0 = time.time()
    while True:
        last = arrival()
        if last is not None and time.time() - last > quiet:
            return last
        if time.time() - t0 > limit:
            raise RuntimeError("bars never went quiet")
        time.sleep(0.2)


# ---------------------------------------------------------------- stacks


class Stack:
    """Starts a stack, runs the producer(s) against it, and collects its bars."""

    def __init__(self, name, dedup=False):
        self.name, self.usage, self.precog, self.engine = name, Usage(), None, None
        if name == "questdb":
            questdb_up(dedup)
            self.usage.container("questdb", "mb-qdb")
            return
        redpanda_up()
        self.usage.container("redpanda", "mb-redpanda")
        if name == "precog+brrrrr":
            self.precog = Precog()
            self.usage.process("precog", self.precog.proc.pid)
        self.bars = Bars()
        if name.endswith("brrrrr"):
            self.engine = Brrrrr(self.precog)
        else:
            proton_up()
            proton_pipeline()
            self.usage.container("proton", "mb-proton")

    def started(self):
        """Once the producer runs: brrrrr starts on the source's first batch."""
        if self.engine and self.engine.proc is None:
            self.engine.start_when_stream()
            self.usage.process("brrrrr", self.engine.proc.pid)
            self.usage.cpu0["brrrrr"] = 0.0

    def produce_bg(self, path, ilp, **kw):
        out = []
        t = threading.Thread(target=lambda: out.append(self.produce(path, ilp, **kw)))
        t.start()
        time.sleep(0.3)
        self.started()
        t.join()
        if not out:
            raise RuntimeError("producer failed")
        return out[0]

    def produce(self, path, ilp, **kw):
        if self.name == "questdb":
            return send_ilp(ilp, **{k: v for k, v in kw.items() if k != "writer"})
        if self.precog:
            return self.precog.produce(path, **kw)
        kw.pop("writer", None)
        return produce_kafka(path, **kw)

    def last_arrival(self):
        if self.name == "questdb":
            return None
        return self.bars.last_arrival()

    def summary(self):
        return qdb_summary() if self.name == "questdb" else summarize(self.bars.bars())

    def down(self):
        if self.engine:
            self.engine.stop()
        if self.name != "questdb":
            self.bars.close()
        if self.precog:
            self.precog.stop()
        docker_rm("mb-redpanda", "mb-proton", "mb-qdb")


def sampler(stack, stop):
    while not stop.is_set():
        stack.usage.sample_memory()
        time.sleep(0.25)


def qdb_done(n, t0, limit=1800):
    """QuestDB: every trade stored and the view caught up with the table."""
    while qdb_scalar("select count() from trades") < n:
        if time.time() - t0 > limit:
            raise RuntimeError("questdb: trades never all stored")
        time.sleep(0.1)
    stored = time.time()
    if QDB_VIEW == "none":
        return stored, stored
    want = qdb_scalar("select count() from trades")
    if QDB_VIEW == "period":  # the last minute never closes
        want = qdb_scalar("select count() from trades where timestamp < (select timestamp_floor('1m', max(timestamp)) from trades)")
    while qdb_scalar("select sum(trades) from bars") < want:
        if time.time() - t0 > limit:
            raise RuntimeError("questdb: view never caught up")
        time.sleep(0.1)
    return stored, time.time()


def catchup(name, data):
    pb, ilp = f"{data}/trades.pb", f"{data}/trades.ilp"
    s = Stack(name)
    stop = threading.Event()
    threading.Thread(target=sampler, args=(s, stop), daemon=True).start()
    try:
        s.usage.start()
        t0 = time.time()
        n = s.produce_bg(pb, ilp)
        acked = time.time() - t0
        if name == "questdb":
            stored, done = qdb_done(n, t0)
            r = {"ingested_s": round(stored - t0, 2), "bars_done_s": round(done - t0, 2)}
        else:
            last = wait_quiet(s.last_arrival)
            r = {"ingested_s": round(acked, 2), "bars_done_s": round(last - t0, 2)}
        stop.set()
        res = {"scenario": "catchup", "stack": name, "trades": n, **r, **s.usage.report(),
               **(s.summary() if not (name == "questdb" and QDB_VIEW == "none") else {})}
        if name == "questdb":
            res["view"] = QDB_VIEW
            res["config"] = {k: v for k, v in os.environ.items() if k.startswith("QDBCFG_")}
        res["cpu_us_per_trade"] = round(res["cpu_total_s"] / n * 1e6, 3)
        res["trades_per_s"] = round(n / r["bars_done_s"])
        return res
    finally:
        stop.set()
        s.down()


def qdb_latency(stop, samples):
    """How long after a minute closes its bar is complete in the view. An immediate or timed view
    holds a minute's row from its first trade on; the minute before it is complete once it shows
    (WAL commits apply in order). A period view writes a minute once it has closed."""
    closes = 60 if QDB_VIEW == "period" else 0
    seen = 0
    while not stop.is_set():
        ts = qdb_scalar("select max(timestamp) from bars")  # ISO string or 0
        now = time.time()
        if ts:
            t = time.mktime(time.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S")) - time.timezone
            if t > seen:
                if seen:
                    samples.append(now - t - closes)
                seen = t
        time.sleep(0.1)


def live(name, data, rate, seconds):
    pb, ilp = f"{data}/trades.pb", f"{data}/trades.ilp"
    s = Stack(name)
    stop = threading.Event()
    threading.Thread(target=sampler, args=(s, stop), daemon=True).start()
    lat_q = []
    try:
        # the probe's queries run on QuestDB's cores: QDB_PROBE=0 measures its CPU without them
        if name == "questdb" and os.environ.get("QDB_PROBE", "1") != "0":
            threading.Thread(target=qdb_latency, args=(stop, lat_q), daemon=True).start()
        s.usage.start()
        t0 = time.time()
        n = s.produce_bg(pb, ilp, rate=rate, limit=int(rate * seconds))
        elapsed = time.time() - t0
        time.sleep(65)  # the last full minute closes
        stop.set()
        usage = s.usage.report()
        if name == "questdb":
            lat = lat_q
        else:
            lat = [at - (int(b["time"]) / 1e6 + 60) for at, b in s.bars.rows if int(b["time"]) / 1e6 > t0 + 1]
        lat.sort()
        pct = lambda p: round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1000) if lat else None
        return {"scenario": "live", "stack": name, "rate": rate, "seconds": round(elapsed), "trades": n,
                "latency_ms_p50": pct(0.5), "latency_ms_p99": pct(0.99), "latency_ms_max": pct(1.0),
                "latency_samples": len(lat), "cores_used": round(usage["cpu_total_s"] / (elapsed + 65), 3), **usage,
                **({"view": QDB_VIEW, "probe": os.environ.get("QDB_PROBE", "1") != "0",
                    "config": {k: v for k, v in os.environ.items() if k.startswith("QDBCFG_")}} if name == "questdb" else {})}
    finally:
        stop.set()
        s.down()


def ab(name, data, rate=50_000, limit=1_000_000):
    """Redundant collectors: every trade sent by collector A alone, then (a fresh stack) by A and
    B, B's copy 0-5 ms later. Both replay the real receive times, paced so they stay in lockstep
    as two collectors of one feed do. `counted_per_trade`: the trades in the bars of the A+B run
    over those of the A run, 1.0 when each trade counts once."""
    pb, ilp = f"{data}/trades.pb", f"{data}/trades.ilp"
    runs = {}
    for collectors in (["collector-a"], ["collector-a", "collector-b"]):
        s = Stack(name, dedup=True)
        try:
            threads = [threading.Thread(target=s.produce, args=(pb, ilp), kwargs=dict(
                writer=w, rate=rate, limit=limit, keep_ts=True, late_us=5000 if w == "collector-b" else 0))
                for w in collectors]
            [t.start() for t in threads]
            time.sleep(0.3)
            s.started()
            [t.join() for t in threads]
            if name == "questdb":
                time.sleep(3)
                while qdb_scalar("select count() from trades") != qdb_scalar("select sum(trades) from bars"):
                    time.sleep(0.5)
            else:
                wait_quiet(s.last_arrival)
            runs[len(collectors)] = s.summary()
        finally:
            s.down()
    return {"scenario": "ab", "stack": name, "trades_per_collector": limit, "a_only": runs[1], "a_and_b": runs[2],
            "counted_per_trade": round(runs[2]["sum_trades"] / runs[1]["sum_trades"], 4)}


def crash(name, data):
    """The engine SIGKILLed after half the trades are in, restarted; bars compared with a clean run."""
    pb, ilp = f"{data}/trades.pb", f"{data}/trades.ilp"
    limit = 2_000_000
    s = Stack(name)
    try:
        s.produce_bg(pb, ilp, limit=limit // 2)
        time.sleep(3)
        if name.endswith("brrrrr"):
            s.engine.kill()
            time.sleep(2)
            s.engine.start()
        else:
            sh("docker", "kill", "-s", "KILL", "mb-proton")
            time.sleep(2)
            sh("docker", "start", "mb-proton")
        # the second half of the same trades: what a source sends after an engine restart
        rest = tempfile.NamedTemporaryFile(delete=False)
        for i, m in enumerate(records(pb, limit)):
            if i >= limit // 2:
                rest.write(varint(len(m)) + m)
        rest.close()
        restarted = time.time()
        s.produce(rest.name, ilp, writer="collector-a2")
        os.unlink(rest.name)
        # until the restarted engine has written, and then gone quiet
        while (s.last_arrival() or 0) < restarted:
            time.sleep(0.5)
        wait_quiet(s.last_arrival, quiet=10)
        return {"scenario": "crash", "stack": name, "trades": limit, **s.summary()}
    finally:
        s.down()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data")
    ap.add_argument("scenario", choices=["catchup", "live", "ab", "crash"])
    ap.add_argument("--stacks", default=",".join(STACKS))
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--rate", type=int, default=20_000)
    ap.add_argument("--seconds", type=int, default=150)
    a = ap.parse_args()
    os.sched_setaffinity(0, {int(LOAD_CORE)})
    out = open(os.path.join(a.data, "results.jsonl"), "a")
    for _ in range(a.reps):
        for name in a.stacks.split(","):
            log(f"== {a.scenario} {name}")
            if a.scenario == "catchup":
                r = catchup(name, a.data)
            elif a.scenario == "live":
                r = live(name, a.data, a.rate, a.seconds)
            elif a.scenario == "ab":
                r = ab(name, a.data)
            else:
                r = crash(name, a.data)
            r["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            print(json.dumps(r), flush=True)
            out.write(json.dumps(r) + "\n")
            out.flush()


if __name__ == "__main__":
    main()
