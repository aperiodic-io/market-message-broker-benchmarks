#!/usr/bin/env python3
"""Charts for the scenarios report.py does not draw: the live and durable rate sweeps, fanout,
deduplicated saturation and failover. Reads results/, writes docs/img/*.svg.

    charts.py [--only live|durable|resources|fanout|dedup|failover]

Same rules as report.py's charts (plain SVG that renders on GitHub, one axis per chart, thin
marks, text in text colours, a <title> tooltip on every mark):
- the load multiples x1..x10 are ordered, so they take a one-hue ramp (validated --ordinal);
- two-series charts use categorical slots 1-2 (validated --pairs all; orange is under 3:1 on
  white, so every chart has value labels and the README has the tables);
- a point that lost messages, or whose client exceeded its CPU budget, carries ⚠.
"""
import argparse
import glob
import json
import math
import os
import re
import statistics

import report as R

ROOT = R.ROOT
IMG = os.path.join(ROOT, "docs", "img")
SLA_MS = 10
SCALES = (1, 2, 5, 10)
# ordinal ramp for x1, x2, x5, x10 (blue 250/400/550/700)
RAMP = {1: "#84b9f3", 2: "#338ced", 5: "#1b64be", 10: "#0e3d7e"}
BLUE, ORANGE = "#257de0", "#f47230"
NAMES = dict(R.NAMES, **{"kafka-leader": "Apache Kafka (acks=leader)", "kafka": "Apache Kafka (acks=all)",
                          "nats-core": "NATS Core (no persistence)"})
ORDER = ["leader0", "kafka", "kafka-leader", "redpanda", "nats", "nats-core", "pulsar", "rabbitmq", "iggy",
         "valkey", "questdb"]
VARIANT_TITLE = {"json-split": "JSON, one topic per channel", "binary-unified": "compact binary, one topic"}


def load(p):
    with open(p) as f:
        return json.load(f)


def verdict(path):
    """The point's check (sla-check.py / fanout-report.py output next to the result): PASS,
    FAIL or INVALID_CLIENT_CPU; None when there is none."""
    for p in (path[:-5] + ".sla.txt", path[:-5] + ".report.txt"):
        if os.path.exists(p):
            with open(p) as f:
                m = re.search(r": (PASS|FAIL|INVALID_CLIENT_CPU)", f.readline())
            if m:
                return m.group(1)
    return None


def defects(r):
    return not R.ok(r)


def text(x, y, s, size=12, fill=R.TEXT, anchor="start", weight=None):
    w = f' font-weight="{weight}"' if weight else ""
    return f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}" text-anchor="{anchor}"{w}>{R.esc(s)}</text>'


def header(title, subtitle):
    return [text(20, 28, title, 17, weight="600"), text(20, 48, subtitle, 12.5, R.TEXT2)]


def log_axis(vals, floor=0.1):
    vals = [v for v in vals if v and v > 0]
    lo = min(1, 10 ** math.floor(math.log10(max(floor, min(vals)))))  # the 10 ms target stays inside
    hi = 10 ** math.ceil(math.log10(max(vals)))
    if hi / lo < 100:
        hi = lo * 100
    return lo, hi


def grid(b, x, lo, hi, y0, y1):
    for t in R.decade_ticks(lo, hi):
        b.append(f'<line x1="{x(t):.1f}" x2="{x(t):.1f}" y1="{y0}" y2="{y1}" stroke="{R.GRID}" stroke-width="1"/>')
        b.append(text(x(t), y1 + 16, R.tick_label(t), 11, R.TEXT2, "middle"))


def sla_line(b, x, y0, y1):
    b.append(f'<line x1="{x(SLA_MS):.1f}" x2="{x(SLA_MS):.1f}" y1="{y0}" y2="{y1}" stroke="{R.TEXT}" '
             f'stroke-width="1.2" stroke-dasharray="4 3"/>')
    b.append(text(x(SLA_MS), y1 + 30, f"{SLA_MS} ms target", 11, R.TEXT, "middle"))


def dot(b, cx, cy, col, tip, r=5.5):
    b.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="{r}" fill="{col}" stroke="{R.SURFACE}" stroke-width="2">'
             f'<title>{R.esc(tip)}</title></circle>')


# ---- rate sweeps (live, durable) ----

def sweep_points(kind, variant, system, linger=""):
    """{scale: (median p99, min, max, flagged, runs)} for one system's sweep; repeats (-rN) are
    summarised by their median, and flagged if any run lost messages or was client-bound."""
    out = {}
    for s in SCALES:
        stem = f"{ROOT}/results/{kind}/{variant}/{system}-{linger}x{s}"
        paths = sorted(glob.glob(stem + "-r[0-9].json")) or ([stem + ".json"] if os.path.exists(stem + ".json") else [])
        if not paths:
            continue
        rs = [load(p) for p in paths]
        p99 = [r["e2e"]["p99_ms"] for r in rs]
        flag = any(defects(r) or verdict(p) == "INVALID_CLIENT_CPU" for r, p in zip(rs, paths))
        out[s] = (statistics.median(p99), min(p99), max(p99), flag, len(rs))
    return out


def sweep_chart(rows, title, subtitle):
    """One row per system (or system and linger): p99 at x1, x2, x5, x10 on one log axis."""
    rows = [(lab, pts) for lab, pts in rows if pts]
    rows.sort(key=lambda lp: (lp[1].get(1, (1e9,))[0]))
    left, right, top, row, w = 330, 120, 96, 30, 980
    h = top + row * len(rows) + 70
    lo, hi = log_axis([v[0] for _, pts in rows for v in pts.values()])
    x = R.log_scale(lo, hi, left, w - right)
    b = header(title, subtitle)
    lx = left
    for s, col in RAMP.items():
        b.append(f'<circle cx="{lx + 5}" cy="72" r="5.5" fill="{col}"/>' + text(lx + 15, 76, f"x{s}"))
        lx += 60
    b.append(text(lx + 10, 76, "times the real-time rate (median of runs where repeated)", 11, R.TEXT2))
    y1 = top + row * len(rows)
    grid(b, x, lo, hi, top - 6, y1)
    sla_line(b, x, top - 6, y1)
    for i, (lab, pts) in enumerate(rows):
        y = top + row * i + row / 2
        flagged = any(v[3] for v in pts.values())
        b.append(text(left - 12, y + 4, lab + (" ⚠" if flagged else ""), 12.5, anchor="end"))
        xs = [x(pts[s][0]) for s in SCALES if s in pts]
        b.append(f'<line x1="{min(xs):.1f}" x2="{max(xs):.1f}" y1="{y}" y2="{y}" stroke="{R.GRID}" stroke-width="2"/>')
        for s in SCALES:
            if s not in pts:
                continue
            med, mn, mx, fl, n = pts[s]
            rng = f" (runs {R.fmt_ms(mn)}–{R.fmt_ms(mx)} ms)" if n > 1 else ""
            dot(b, x(med), y, RAMP[s], f"{lab} x{s}: p99 {R.fmt_ms(med)} ms{rng}{' ⚠' if fl else ''}")
        last = max(pts)
        b.append(text(max(xs) + 10, y + 4, f"x{last} {R.fmt_ms(pts[last][0])}" + ("" if R.fmt_ms(pts[last][0]).endswith("s") else " ms"), 11, R.TEXT2))
    b.append(text(w - 20, h - 8, "p99 end-to-end latency, log scale · ⚠ a point lost messages or its client exceeded the CPU budget", 11, R.TEXT2, "end"))
    return R.svg_doc(w, h, "".join(b), title, subtitle)


def live_and_durable():
    out = []
    for variant in ("json-split", "binary-unified"):
        rows = [(NAMES[s], sweep_points("live", variant, s)) for s in ORDER]
        out.append((f"live-{variant}.svg", sweep_chart(rows, f"Fixed multiples of the real-time load: {VARIANT_TITLE[variant]}",
                                                         "busiest minute before the spike, no linger, two subscribers: p99 end-to-end latency")))
        for l, ms in (("1ms", 1), ("5ms", 5)):
            rows = [(NAMES[s], sweep_points("durable", variant, s, f"{l}-")) for s in ORDER]
            out.append((f"durable-{l}-{variant}.svg", sweep_chart(rows, f"The same sweep with {ms} ms linger: {VARIANT_TITLE[variant]}",
                                                                   f"producers wait up to {ms} ms to fill a batch: p99 end-to-end latency")))
    return out


# ---- CPU and memory at the same throughput (the real-time load) ----

def resources_chart():
    """Broker CPU and peak memory per system in the real-time load, where every system is offered the
    same messages at the same rate: two small multiples (one axis each), one bar per system."""
    rs = [r for r in R.load(sorted(glob.glob(f"{ROOT}/results/replay-1x/*.json"))) if r["system"] != "null"]
    rs = [r for r in rs if (r.get("resources") or {}).get("broker_cpu_cores")]
    if not rs:
        return None
    rs.sort(key=lambda r: r["resources"]["broker_cpu_cores"])
    offered = max(R.window(r)[0] for r in rs)
    def mem(r):
        res = r["resources"]
        return (res.get("broker_rss_peak_mb") or res.get("broker_mem_peak_mb")) / 1024
    def behind(r):
        return R.window(r)[0] < 0.97 * offered or bool(defects(r))
    left, gap, pw, right, top, row = 250, 60, 330, 30, 96, 30
    w = left + 2 * pw + gap + right
    h = top + row * len(rs) + 64
    title = "CPU and memory at the same throughput"
    sub = "real-time load: every system offered the same 38.2M messages at 38k msg/s on average (84k peaks)"
    b = header(title, sub)
    panels = [("broker CPU, cores (of 6)", lambda r: r["resources"]["broker_cpu_cores"], 6, lambda v: f"{v:.2f}", lambda v: f"{v:g}"),
              ("broker memory, peak RSS (GiB)", mem, None, lambda v: f"{v:.1f} GiB", lambda v: f"{v:g}")]
    for k, (label, f, vmax, fmt, tick) in enumerate(panels):
        x0 = left + k * (pw + gap)
        vmax = vmax or math.ceil(max(f(r) for r in rs) / 2) * 2
        xs = lambda v, x0=x0, vmax=vmax: x0 + v / vmax * (pw - 70)
        b.append(text(x0, top - 18, label, size=12.5, weight="600"))
        step = 1 if vmax <= 6 else 2
        v = 0
        while v <= vmax + 1e-9:
            b.append(f'<line x1="{xs(v):.1f}" x2="{xs(v):.1f}" y1="{top - 6}" y2="{top + row * len(rs)}" stroke="{R.GRID}" stroke-width="1"/>')
            b.append(text(xs(v), top + row * len(rs) + 16, tick(v), size=11, fill=R.TEXT2, anchor="middle"))
            v += step
        for i, r in enumerate(rs):
            y = top + row * i
            val = f(r)
            bw = max(4, xs(val) - x0)
            tip = f"{R.name(r)}: {fmt(val)}" + (" (fell behind or lost messages)" if behind(r) else "")
            b.append(f'<path d="M{x0},{y + 7} h{bw - 4:.1f} a4,4 0 0 1 4,4 v{row - 22} a4,4 0 0 1 -4,4 h-{bw - 4:.1f} z" fill="{BLUE}"><title>{R.esc(tip)}</title></path>')
            b.append(text(x0 + bw + 6, y + row / 2 + 4, fmt(val), size=11.5, fill=R.TEXT2))
    for i, r in enumerate(rs):
        y = top + row * i
        b.append(text(left - 12, y + row / 2 + 4, R.name(r) + (" ⚠" if behind(r) else ""), size=13, anchor="end"))
    b.append(text(w - 20, h - 8, "sorted by broker CPU · ⚠ delivered less than offered or lost messages, so its cost is for less work",
                  size=11, fill=R.TEXT2, anchor="end"))
    return R.svg_doc(w, h, "".join(b), title, sub)


# ---- fanout ----

def fanout_chart(variant):
    """Per system and subscriber count: the live subscribers' p99 alone (control) and beside a
    slow and a late subscriber."""
    rows = []
    for s in ORDER:
        for n in (10, 20):
            p, c = f"{ROOT}/results/fanout/{variant}/{s}-{n}.json", f"{ROOT}/results/fanout/{variant}/{s}-{n}-control.json"
            if not (os.path.exists(p) and os.path.exists(c)):
                continue
            r, rc = load(p), load(c)
            live = r["consumer"][:n]
            p99 = max(x["e2e"]["p99_ms"] for x in live)
            flag = any(x["missing"] or x["duplicates"] or x["reordered"] for x in live) or r["failed"] or \
                verdict(p) == "INVALID_CLIENT_CPU"
            rows.append((f"{NAMES[s]}, {n} live", rc["e2e"]["p99_ms"], p99, flag))
    if not rows:
        return None
    rows.sort(key=lambda t: t[2])
    left, right, top, row, w = 260, 110, 96, 28, 900
    h = top + row * len(rows) + 70
    lo, hi = log_axis([v for t in rows for v in t[1:3]])
    x = R.log_scale(lo, hi, left, w - right)
    title = f"Fanout: {VARIANT_TITLE[variant]}"
    sub = "10 or 20 live subscribers, then the same with one slow (1 ms per message) and one late (from the start) subscriber"
    b = header(title, sub)
    b.append(f'<circle cx="{left + 5}" cy="72" r="5.5" fill="{BLUE}"/>' + text(left + 15, 76, "live subscribers only"))
    b.append(f'<circle cx="{left + 170}" cy="72" r="5.5" fill="{ORANGE}"/>' + text(left + 180, 76, "with a slow and a late subscriber"))
    y1 = top + row * len(rows)
    grid(b, x, lo, hi, top - 6, y1)
    sla_line(b, x, top - 6, y1)
    for i, (lab, ctl, p99, flag) in enumerate(rows):
        y = top + row * i + row / 2
        b.append(text(left - 12, y + 4, lab + (" ⚠" if flag else ""), 12.5, anchor="end"))
        b.append(f'<line x1="{x(min(ctl, p99)):.1f}" x2="{x(max(ctl, p99)):.1f}" y1="{y}" y2="{y}" stroke="{R.GRID}" stroke-width="2"/>')
        dot(b, x(ctl), y, BLUE, f"{lab}, live only: p99 {R.fmt_ms(ctl)} ms")
        dot(b, x(p99), y, ORANGE, f"{lab}, with slow and late: live p99 {R.fmt_ms(p99)} ms{' ⚠' if flag else ''}")
        v = R.fmt_ms(p99)
        b.append(text(x(max(ctl, p99)) + 10, y + 4, v + ("" if v.endswith("s") else " ms"), 11, R.TEXT2))
    b.append(text(w - 20, h - 8, "p99 end-to-end latency of the live subscribers, log scale · ⚠ live subscribers missed messages or the client exceeded its CPU budget", 11, R.TEXT2, "end"))
    return R.svg_doc(w, h, "".join(b), title, sub)


# ---- deduplicated saturation ----

def dedup_chart():
    rs = R.load(sorted(glob.glob(f"{ROOT}/results/saturate-dedup/*.json")))
    if not rs:
        return None
    for r in rs:  # unique events: copies acknowledged / 2 (two publishers per event)
        r["throughput"] = dict(r["throughput"], acked_per_s=r["throughput"]["acked_per_s"] / 2)
    title = "Two feed handlers, one copy: unique events per second"
    return R.throughput_chart(rs, title, "both handlers publish every event with the same deduplication id; acknowledged copies / 2").replace(
        "acknowledged messages per second: bar the median run", "unique events per second (copies acknowledged / 2): bar the median run")


# ---- failover ----

def failover_chart():
    """One panel per system: messages delivered per second to subscriber 0, with the kill."""
    paths = [p for p in sorted(glob.glob(f"{ROOT}/results/failover/*.json")) if "-follow-" not in p]
    rs = []
    for p in paths:
        r = load(p)
        fi = r.get("failure_injection") or {}
        if not fi.get("killed_at") or not r.get("timeline"):
            continue
        from datetime import datetime
        parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")[:26] + "+00:00" if "." in s else s.replace("Z", "+00:00"))
        try:
            kill = (parse(fi["killed_at"]) - parse(r["started_at"])).total_seconds()
        except Exception:
            continue
        rs.append((r, kill))
    if not rs:
        return None
    rs.sort(key=lambda t: ORDER.index(t[0]["system"]) if t[0]["system"] in ORDER else 99)
    left, right, w, ph, gap, top = 340, 30, 980, 46, 14, 80
    T = max(len(r["timeline"]) for r, _ in rs)
    h = top + len(rs) * (ph + gap) + 50
    xs = lambda t: left + t / T * (w - left - right)
    title = "Failover: one node killed during the real-time load"
    sub = "messages delivered per second to subscriber 0; the dashed line is the kill; drain after the schedule ends"
    b = header(title, sub)
    for i, (r, kill) in enumerate(rs):
        pt = top + i * (ph + gap)
        tl = r["timeline"]
        # scaled to the schedule's peak; catch-up bursts above 1.5x it are clipped (marked)
        vmax = 1.5 * max(s["sent"] for s in tl) or 1
        y = lambda v: pt + ph - min(v, vmax) / vmax * ph
        miss = max(c["missing"] for c in r["consumer"])
        lab = NAMES.get(r["system"], r["system"])
        b.append(text(left - 12, pt + ph / 2 - 2, lab + (" ⚠" if miss or r["failed"] else ""), 12.5, anchor="end"))
        note = f"p99 {R.fmt_ms(r['e2e']['p99_ms'])}{'' if R.fmt_ms(r['e2e']['p99_ms']).endswith('s') else ' ms'}"
        note += f" · {miss:,} missing" if miss else " · nothing missing"
        if r["failed"]:
            note += f" · {r['failed']:,} publishes failed"
        b.append(text(left - 12, pt + ph / 2 + 13, note, 10.5, R.TEXT2, "end"))
        b.append(f'<line x1="{left}" x2="{w - right}" y1="{pt + ph}" y2="{pt + ph}" stroke="{R.GRID}" stroke-width="1"/>')
        pts = " ".join(f"{xs(s['t']):.1f},{y(s['recv']):.1f}" for s in tl)
        b.append(f'<polygon points="{xs(0):.1f},{pt + ph} {pts} {xs(tl[-1]["t"]):.1f},{pt + ph}" fill="#cce3fd"/>')
        b.append(f'<polyline points="{pts}" fill="none" stroke="{BLUE}" stroke-width="1.5"><title>{R.esc(lab)}: delivered per second</title></polyline>')
        for s_ in tl:
            if s_["recv"] > vmax:
                b.append(f'<path d="M{xs(s_["t"]) - 3:.1f},{pt + 4:.1f} l3,-6 l3,6 z" fill="{BLUE}"><title>{R.esc(lab)}: {s_["recv"]:,} at {s_["t"]} s (clipped)</title></path>')
        b.append(f'<line x1="{xs(kill):.1f}" x2="{xs(kill):.1f}" y1="{pt - 4}" y2="{pt + ph}" stroke="{R.TEXT}" stroke-width="1.2" stroke-dasharray="4 3"><title>{R.esc(r["failure_injection"]["node"])} killed at {kill:.0f} s</title></line>')
    ax = top + len(rs) * (ph + gap)
    for m in range(0, T // 60 + 1):
        b.append(text(xs(m * 60), ax + 8, f"{m}", 11, R.TEXT2, "middle"))
    b.append(text(w - 20, h - 10, "minutes into the run · each panel scaled to 1.5x its scheduled peak (▲ a second above it) · ⚠ messages missing or publishes failed", 11, R.TEXT2, "end"))
    return R.svg_doc(w, h, "".join(b), title, sub)


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--only")
    args = a.parse_args()
    os.makedirs(IMG, exist_ok=True)
    jobs = {"live": lambda: [f for f in live_and_durable()],
            "resources": lambda: [("replay-1x-resources.svg", resources_chart())],
            "fanout": lambda: [(f"fanout-{v}.svg", fanout_chart(v)) for v in ("json-split", "binary-unified")],
            "dedup": lambda: [("saturate-dedup-throughput.svg", dedup_chart())],
            "failover": lambda: [("failover-delivery.svg", failover_chart())]}
    for k, job in jobs.items():
        if args.only and args.only not in (k, "durable" if k == "live" else k):
            continue
        for fname, svg in job():
            if svg:
                with open(os.path.join(IMG, fname), "w") as f:
                    f.write(svg)
                print("wrote docs/img/" + fname)


if __name__ == "__main__":
    main()
