#!/usr/bin/env python3
"""Summarise result files into a markdown table and SVG charts.

    report.py [--scenario NAME] results/<label>.json ... > table.md
    (charts are written to docs/img/<scenario>-*.svg)

Charts are plain SVG (they render on GitHub), drawn to the repository's chart rules: one
axis per chart, categorical colours in a fixed order, text in text colours, thin marks.
"""
import argparse
import html
import json
import math
import os
import sys
from cpu_budget import client_limit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Display names and a fixed order (colours follow the system, never its rank).
NAMES = {
    "leader0": "Leader0", "kafka": "Apache Kafka", "redpanda": "Redpanda", "nats": "NATS JetStream",
    "pulsar": "Apache Pulsar", "rabbitmq": "RabbitMQ Streams", "iggy": "Apache Iggy", "valkey": "Valkey Streams", "questdb": "QuestDB (1 node, 1 copy)",
    "null": "harness floor (no broker)",
    # the replay rerun with a 512 MiB JetStream stream cap (results/replay-1x/nats.json ran at 128 MiB)
    "nats-max-bytes-512mib": "NATS JetStream, 512 MiB stream",
}
# Three percentile series: categorical slots 1-3 (validate all-pairs in light and dark).
PCT_COLORS = [("p50", "#257de0"), ("p99", "#f47230"), ("p99.9", "#00b894")]
TEXT, TEXT2, GRID, SURFACE, RATE = "#191919", "#666666", "#e6e6e6", "#ffffff", "#9c9c9c"


def load(paths):
    rs = []
    for p in paths:
        r = json.load(open(p))
        r["_path"] = p
        rs.append(r)
    return rs


def ok(r):
    """A run counts as keeping up when nothing was lost and the consumers drained."""
    c = r["consumer"]
    return all(all(x.get(k, 0) == 0 for k in ("missing", "duplicates", "reordered", "malformed")) for x in c) and r["failed"] == 0


def fmt_ms(v):
    if v is None:
        return "n/a"
    if v >= 1000:
        return f"{v / 1000:.1f} s"
    if v >= 100:
        return f"{v:.0f}"
    if v >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def client_cell(res, cores=1, limit=None):
    c = (res or {}).get("client") or {}
    if not c:
        return ""
    b = c.get("cpu_cores_busiest_10s", c.get("cpu_cores", 0))
    threshold = limit if limit is not None else 0.97 * cores
    return f"{b:.2f}" + (" ⚠ over budget" if b >= threshold else "")


def phases(r):
    """Median of the per-minute p99s over the calm minutes and over the spike minutes (those
    scheduling more than twice the quietest measured minute)."""
    m = r["minutes"][r["warmup_s"] // 60:]
    hot = 2 * min(x["sent"] for x in m)
    med = lambda xs: sorted(xs)[len(xs) // 2] if xs else None
    return med([x["p99_ms"] for x in m if x["sent"] <= hot]), med([x["p99_ms"] for x in m if x["sent"] > hot])


def name(r):
    b = r["label"].split("/")[-1]
    import re
    b = re.sub(r"-r\d+$", "", b)
    return NAMES.get(b, NAMES.get(r["system"], r["label"]))


def delivered_cell(r):
    c = r["consumer"]
    missing = max(x["missing"] for x in c)
    dups = max(x["duplicates"] for x in c)
    reord = max(x["reordered"] for x in c)
    malformed = max(x.get("malformed", 0) for x in c)
    if missing == 0 and dups == 0 and reord == 0 and malformed == 0 and r["failed"] == 0:
        return "all, in order"
    parts = []
    if missing:
        parts.append(f"**{missing:,} missing**")
    if dups:
        parts.append(f"{dups:,} duplicates")
    if reord:
        parts.append(f"{reord:,} out of order")
    if malformed:
        parts.append(f"{malformed:,} malformed")
    if r["failed"]:
        parts.append(f"{r['failed']:,} publishes failed")
    return ", ".join(parts)


def window(r):
    """Delivered messages per second at subscriber 0 over the measured window: average and peak."""
    t = r["timeline"][r["warmup_s"]:r["warmup_s"] + r["measured_s"]]
    recv = [s["recv"] for s in t]
    return (sum(recv) / len(recv) if recv else 0), max(recv, default=0)


def fmt_rate(v):
    return f"{v / 1000:,.0f}k" if v >= 10000 else f"{v / 1000:,.1f}k"


def broker(r, key, fmt):
    res = r.get("resources") or {}
    if r["system"] == "null" or res.get(key) is None:
        return "–"
    return fmt(res[key])


def table(rs):
    """Latency of a real-time load run."""
    out = []
    out.append("| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |")
    out.append("|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for r in sorted(rs, key=lambda r: (not ok(r), r["e2e"]["p99_ms"] or 1e9)):
        ack = r["ack"]["p99_ms"] if r["ack"]["count"] else None
        calm, spike = phases(r)
        out.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            name(r), fmt_ms(r["e2e"]["p50_ms"]), fmt_ms(r["e2e"]["p99_ms"]), fmt_ms(r["e2e"]["p999_ms"]),
            fmt_ms(r["e2e"]["max_ms"]), fmt_ms(calm), fmt_ms(spike), fmt_ms(ack), delivered_cell(r)))
    return "\n".join(out)


def resources_table(rs, cores=3):
    """CPU, memory and throughput of a real-time load run (every system is offered the same messages)."""
    out = []
    out.append("| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (cores) |")
    out.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in sorted(rs, key=lambda r: ((r.get("resources") or {}).get("cpu_us_per_msg") or 0) if r["system"] != "null" else -1):
        avg, peak = window(r)
        out.append("| {} | {} | {} | {} | {} | {} | {} | {} |".format(
            name(r), fmt_rate(avg), fmt_rate(peak), f"{r['avg_mb_per_s']:.1f}",
            broker(r, "broker_cpu_cores", lambda v: f"{v:.2f}"), broker(r, "cpu_us_per_msg", lambda v: f"{v:.0f}"),
            broker(r, "broker_mem_peak_mb", lambda v: f"{v / 1024:.1f} GiB"), client_cell(r.get("resources"), limit=client_limit(r))))
    return "\n".join(out)


def base(r):
    """A run's label without its scenario and run number: the row it belongs to."""
    import re
    return re.sub(r"-r\d+$", "", r["label"].split("/")[-1])


def by_system(rs):
    """Saturation runs grouped by row (label without the run number), each group sorted by
    acknowledged msg/s."""
    groups = {}
    for r in rs:
        groups.setdefault(base(r), []).append(r)
    for g in groups.values():
        g.sort(key=lambda r: r["throughput"]["acked_per_s"])
    return groups


def worst_delivery(g):
    """Maximum of each delivery defect over all runs and subscribers."""
    consumers = [c for r in g for c in r["consumer"]]
    aggregate = {"consumer": [{key: max(c.get(key, 0) for c in consumers) for key in ("missing", "duplicates", "reordered", "malformed")}],
                 "failed": max(r["failed"] for r in g)}
    return delivered_cell(aggregate)


def saturation_table(rs, cores=2, client_cores=2):
    """Saturation runs: as fast as each system takes the messages; the median of the runs."""
    groups = by_system(rs)
    dedup = any(r.get("dup_feeds", 1) > 1 for r in rs)
    rate = "unique msg/s (copies acked / 2)" if dedup else "acknowledged msg/s"
    out = [f"| System | {rate}, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |",
           "|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|"]
    def key(g):
        return -g[len(g) // 2]["throughput"]["acked_per_s"]
    for sys_, g in sorted(groups.items(), key=lambda kv: key(kv[1])):
        r = g[len(g) // 2]  # the median run
        t = r["throughput"]
        div = max(1, r.get("dup_feeds", 1))
        acked = [x["throughput"]["acked_per_s"] / div for x in g]
        rng = f"{fmt_rate(min(acked))}–{fmt_rate(max(acked))} ({len(g)} runs)" if len(g) > 1 else "1 run"
        res = r.get("resources") or {}
        mem = "broker_rss_peak_mb" if res.get("broker_rss_peak_mb") else "broker_mem_peak_mb"
        out.append("| {} | **{}** | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            name(r), fmt_rate(t["acked_per_s"] / div), rng, f"{t['acked_mb_per_s'] / div:.0f}",
            fmt_rate(t.get("acked_10s_p5_per_s", 0) / div) if t.get("acked_10s_p5_per_s") else "–",
            f"{t['acked_cv'] * 100:.0f}%" if t.get("acked_cv") is not None else "–",
            fmt_rate(t["delivered_per_s"]), fmt_ms(r["e2e"]["p50_ms"]), fmt_ms(r["e2e"]["p99_ms"]),
            broker(r, "broker_cpu_cores", lambda v: f"{v:.2f}"),
            broker(r, "cpu_us_per_msg", lambda v: f"{v * div:.1f}"),
            broker(r, mem, lambda v: f"{v / 1024:.1f} GiB"), worst_delivery(g),
            client_cell(res, client_cores, client_limit(r))))
    return "\n".join(out)


def esc(s):
    return html.escape(str(s))


def log_scale(lo, hi, a, b):
    llo, lhi = math.log10(lo), math.log10(hi)
    return lambda v: a + (math.log10(max(lo, min(hi, v))) - llo) / (lhi - llo) * (b - a)


def decade_ticks(lo, hi):
    t, v = [], 10 ** math.floor(math.log10(lo))
    steps = (1,) if hi / lo > 1000 else (1, 2, 5)
    while v <= hi * 1.0001:
        for m in steps:
            if lo <= v * m <= hi:
                t.append(v * m)
        v *= 10
    return t


def tick_label(v):
    if v >= 1000:
        return f"{v / 1000:g} s"
    return f"{v:g} ms"


def svg_doc(w, h, body, title, desc):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
            f'font-family="-apple-system,BlinkMacSystemFont,Segoe UI,Helvetica,Arial,sans-serif">'
            f'<title>{esc(title)}</title><desc>{esc(desc)}</desc>'
            f'<rect width="{w}" height="{h}" fill="{SURFACE}"/>{body}</svg>\n')


def dot_plot(rs, title, subtitle):
    """One row per system: p50, p99, p99.9 end-to-end latency on a log axis."""
    rs = sorted(rs, key=lambda r: (not ok(r), r["e2e"]["p99_ms"] or 1e9))
    left, right, top, row = 190, 40, 86, 34
    w = 860
    h = top + row * len(rs) + 50
    vals = [r["e2e"][k] for r in rs for k in ("p50_ms", "p99_ms", "p999_ms") if r["e2e"][k]]
    lo = 10 ** math.floor(math.log10(max(0.01, min(vals))))
    hi = 10 ** math.ceil(math.log10(max(vals)))
    x = log_scale(lo, hi, left, w - right)
    b = [f'<text x="20" y="28" font-size="17" font-weight="600" fill="{TEXT}">{esc(title)}</text>',
         f'<text x="20" y="48" font-size="12.5" fill="{TEXT2}">{esc(subtitle)}</text>']
    # legend
    lx = left
    for name, col in PCT_COLORS:
        b.append(f'<circle cx="{lx + 5}" cy="68" r="5" fill="{col}"/><text x="{lx + 15}" y="72" font-size="12" fill="{TEXT}">{name}</text>')
        lx += 70
    for t in decade_ticks(lo, hi):
        b.append(f'<line x1="{x(t):.1f}" x2="{x(t):.1f}" y1="{top - 8}" y2="{top + row * len(rs)}" stroke="{GRID}" stroke-width="1"/>')
        b.append(f'<text x="{x(t):.1f}" y="{top + row * len(rs) + 18}" font-size="11" fill="{TEXT2}" text-anchor="middle">{tick_label(t)}</text>')
    for i, r in enumerate(rs):
        y = top + row * i + row / 2
        name = globals()["name"](r)
        b.append(f'<text x="{left - 12}" y="{y + 4}" font-size="13" fill="{TEXT}" text-anchor="end">{esc(name)}{"" if ok(r) else " ⚠"}</text>')
        p = [r["e2e"]["p50_ms"], r["e2e"]["p99_ms"], r["e2e"]["p999_ms"]]
        b.append(f'<line x1="{x(p[0]):.1f}" x2="{x(p[2]):.1f}" y1="{y}" y2="{y}" stroke="{RATE}" stroke-width="2" stroke-linecap="round"/>')
        for (pname, col), v in zip(PCT_COLORS, p):
            b.append(f'<circle cx="{x(v):.1f}" cy="{y}" r="5.5" fill="{col}" stroke="{SURFACE}" stroke-width="2"><title>{esc(name)} {pname}: {fmt_ms(v)} ms</title></circle>')
        b.append(f'<text x="{x(p[2]) + 10:.1f}" y="{y + 4}" font-size="11" fill="{TEXT2}">{fmt_ms(p[1])} / {fmt_ms(p[2])}</text>')
    b.append(f'<text x="{w - right}" y="{h - 8}" font-size="11" fill="{TEXT2}" text-anchor="end">end-to-end latency, log scale (labels: p99 / p99.9 ms) · ⚠ lost messages</text>')
    return svg_doc(w, h, "".join(b), title, subtitle)


def timeline(rs, title, subtitle):
    """Offered message rate (top), then one panel per system: p99 end-to-end latency per second."""
    rs = sorted(rs, key=lambda r: (not ok(r), r["e2e"]["p99_ms"] or 1e9))
    left, right, w = 170, 46, 876
    ph, gap, top = 54, 12, 70
    rate_h = 70
    n = len(rs)
    h = top + rate_h + 24 + n * (ph + gap) + 40
    secs = max(len(r["timeline"]) for r in rs)
    T = rs[0]["warmup_s"] + rs[0]["measured_s"]
    xs = lambda t: left + t / T * (w - left - right)
    b = [f'<text x="20" y="28" font-size="17" font-weight="600" fill="{TEXT}">{esc(title)}</text>',
         f'<text x="20" y="48" font-size="12.5" fill="{TEXT2}">{esc(subtitle)}</text>']
    # rate panel
    rate = [s["sent"] for s in rs[0]["timeline"][:T]]
    rmax = max(rate) * 1.1
    y0 = top + rate_h
    pts = " ".join(f"{xs(i):.1f},{y0 - v / rmax * rate_h:.1f}" for i, v in enumerate(rate))
    b.append(f'<polygon points="{xs(0):.1f},{y0} {pts} {xs(len(rate) - 1):.1f},{y0}" fill="#cce3fd"/>')
    b.append(f'<polyline points="{pts}" fill="none" stroke="#257de0" stroke-width="1.5"/>')
    b.append(f'<text x="{left - 12}" y="{top + 20}" font-size="12.5" fill="{TEXT}" text-anchor="end">messages / s</text>')
    b.append(f'<text x="{left - 12}" y="{top + 36}" font-size="11" fill="{TEXT2}" text-anchor="end">peak {max(rate):,}</text>')
    wu = rs[0]["warmup_s"]
    b.append(f'<rect x="{xs(0):.1f}" y="{top}" width="{xs(wu) - xs(0):.1f}" height="{h - top - 40}" fill="#000" fill-opacity="0.035"/>')
    b.append(f'<text x="{xs(wu / 2):.1f}" y="{top - 6}" font-size="11" fill="{TEXT2}" text-anchor="middle">warm-up</text>')
    # latency panels share one log scale
    vals = sorted(s["p99_ms"] for r in rs for s in r["timeline"][r["warmup_s"]:T] if s["p99_ms"] > 0)
    lo = 10 ** math.floor(math.log10(max(0.05, vals[len(vals) // 200])))
    hi = 10 ** math.ceil(math.log10(vals[min(len(vals) - 1, len(vals) * 995 // 1000)]))  # clipped above
    for i, r in enumerate(rs):
        pt = top + rate_h + 24 + i * (ph + gap)
        y = log_scale(lo, hi, pt + ph, pt)
        name = globals()["name"](r)
        b.append(f'<text x="{left - 12}" y="{pt + ph / 2 + 4}" font-size="12.5" fill="{TEXT}" text-anchor="end">{esc(name)}</text>')
        t, k = lo, 0
        decades = round(math.log10(hi / lo))
        while t <= hi * 1.001:
            b.append(f'<line x1="{left}" x2="{w - right}" y1="{y(t):.1f}" y2="{y(t):.1f}" stroke="{GRID}" stroke-width="1"/>')
            if decades <= 3 or k % 2 == 0:
                b.append(f'<text x="{w - right + 3}" y="{y(t) + 3:.1f}" font-size="9" fill="{TEXT2}">{tick_label(t)}</text>')
            t *= 10
            k += 1
        line = [(xs(s["t"]), y(s["p99_ms"])) for s in r["timeline"][:T] if s["p99_ms"] > 0]
        b.append('<polyline points="{}" fill="none" stroke="#f47230" stroke-width="1.2"/>'.format(" ".join(f"{a:.1f},{c:.1f}" for a, c in line)))
    ax = top + rate_h + 24 + n * (ph + gap) + 4
    for m in range(0, T // 60 + 1, 2):
        b.append(f'<text x="{xs(m * 60):.1f}" y="{ax + 12}" font-size="11" fill="{TEXT2}" text-anchor="middle">{m}</text>')
    b.append(f'<text x="{w - right}" y="{ax + 30}" font-size="11" fill="{TEXT2}" text-anchor="end">minutes into the run · orange: p99 end-to-end latency of each second (log scale, same for every panel, clipped at the top)</text>')
    return svg_doc(w, h, "".join(b), title, subtitle)


def rate_chart(r, title, subtitle):
    """Messages per second the real-time load schedules (one series: the title names it)."""
    left, right, top, w, ph = 70, 30, 70, 860, 220
    h = top + ph + 50
    T = r["warmup_s"] + r["measured_s"]
    rate = [s["sent"] for s in r["timeline"][:T]]
    rmax = max(rate)
    step = 10 ** math.floor(math.log10(rmax))
    for m in (1, 2, 2.5, 5, 10):
        if rmax / (step * m) <= 5:
            step *= m
            break
    top_v = math.ceil(rmax / step) * step
    xs = lambda t: left + t / T * (w - left - right)
    ys = lambda v: top + ph - v / top_v * ph
    b = [f'<text x="20" y="28" font-size="17" font-weight="600" fill="{TEXT}">{esc(title)}</text>',
         f'<text x="20" y="48" font-size="12.5" fill="{TEXT2}">{esc(subtitle)}</text>']
    v = 0
    while v <= top_v:
        b.append(f'<line x1="{left}" x2="{w - right}" y1="{ys(v):.1f}" y2="{ys(v):.1f}" stroke="{GRID}" stroke-width="1"/>')
        b.append(f'<text x="{left - 8}" y="{ys(v) + 4:.1f}" font-size="11" fill="{TEXT2}" text-anchor="end">{v / 1000:g}k</text>')
        v += step
    wu = r["warmup_s"]
    b.append(f'<rect x="{xs(0):.1f}" y="{top}" width="{xs(wu) - xs(0):.1f}" height="{ph}" fill="#000" fill-opacity="0.035"/>')
    b.append(f'<text x="{xs(wu / 2):.1f}" y="{top - 6}" font-size="11" fill="{TEXT2}" text-anchor="middle">warm-up</text>')
    pts = " ".join(f"{xs(i):.1f},{ys(x):.1f}" for i, x in enumerate(rate))
    b.append(f'<polygon points="{xs(0):.1f},{ys(0):.1f} {pts} {xs(len(rate) - 1):.1f},{ys(0):.1f}" fill="#cce3fd"/>')
    b.append(f'<polyline points="{pts}" fill="none" stroke="#257de0" stroke-width="1.5"/>')
    pk = max(range(len(rate)), key=lambda i: rate[i])
    b.append(f'<circle cx="{xs(pk):.1f}" cy="{ys(rate[pk]):.1f}" r="4" fill="#257de0" stroke="{SURFACE}" stroke-width="2"/>')
    b.append(f'<text x="{xs(pk) + 8:.1f}" y="{ys(rate[pk]) + 4:.1f}" font-size="11" fill="{TEXT}">{rate[pk]:,}/s</text>')
    for m in range(0, T // 60 + 1, 2):
        b.append(f'<text x="{xs(m * 60):.1f}" y="{top + ph + 18}" font-size="11" fill="{TEXT2}" text-anchor="middle">{m}</text>')
    b.append(f'<text x="{w - right}" y="{h - 8}" font-size="11" fill="{TEXT2}" text-anchor="end">minutes into the real-time load (21:02 UTC = 0) · messages scheduled per second, all channels</text>')
    return svg_doc(w, h, "".join(b), title, subtitle)


def throughput_chart(rs, title, subtitle):
    """One bar per system: acknowledged messages per second at saturation (one series)."""
    groups = by_system([r for r in rs if r["system"] != "null"])
    rs = sorted([g[len(g) // 2] for g in groups.values()], key=lambda r: -r["throughput"]["acked_per_s"])
    lo = {base(r): groups[base(r)][0]["throughput"]["acked_per_s"] for r in rs}
    hi = {base(r): groups[base(r)][-1]["throughput"]["acked_per_s"] for r in rs}
    left, right, top, row, w = 230, 110, 70, 30, 860
    h = top + row * len(rs) + 40
    vmax = max(hi.values()) * 1.05
    xs = lambda v: left + v / vmax * (w - left - right)
    b = [f'<text x="20" y="28" font-size="17" font-weight="600" fill="{TEXT}">{esc(title)}</text>',
         f'<text x="20" y="48" font-size="12.5" fill="{TEXT2}">{esc(subtitle)}</text>']
    step = 10 ** math.floor(math.log10(vmax / 4))
    for m in (1, 2, 5, 10):
        if vmax / (step * m) <= 6:
            step *= m
            break
    v = 0
    while v <= vmax:
        b.append(f'<line x1="{xs(v):.1f}" x2="{xs(v):.1f}" y1="{top - 6}" y2="{top + row * len(rs)}" stroke="{GRID}" stroke-width="1"/>')
        b.append(f'<text x="{xs(v):.1f}" y="{top + row * len(rs) + 16}" font-size="11" fill="{TEXT2}" text-anchor="middle">{v / 1000:g}k</text>')
        v += step
    for i, r in enumerate(rs):
        y = top + row * i
        t = r["throughput"]["acked_per_s"]
        b.append(f'<text x="{left - 12}" y="{y + row / 2 + 4}" font-size="13" fill="{TEXT}" text-anchor="end">{esc(name(r))}</text>')
        bw = max(2, xs(t) - left)
        b.append(f'<path d="M{left},{y + 7} h{bw - 4:.1f} a4,4 0 0 1 4,4 v{row - 22} a4,4 0 0 1 -4,4 h-{bw - 4:.1f} z" fill="#257de0"><title>{esc(name(r))}: {t:,.0f} msg/s</title></path>')
        k = base(r)
        if hi[k] > lo[k]:
            # the range across runs
            b.append(f'<line x1="{xs(lo[k]):.1f}" x2="{xs(hi[k]):.1f}" y1="{y + row / 2}" y2="{y + row / 2}" stroke="{TEXT}" stroke-width="1.5"/>')
            for v in (lo[k], hi[k]):
                b.append(f'<line x1="{xs(v):.1f}" x2="{xs(v):.1f}" y1="{y + row / 2 - 5}" y2="{y + row / 2 + 5}" stroke="{TEXT}" stroke-width="1.5"/>')
        b.append(f'<text x="{max(left + bw, xs(hi[k])) + 8:.1f}" y="{y + row / 2 + 4}" font-size="12" fill="{TEXT}">{t / 1000:,.0f}k msg/s</text>')
    b.append(f'<text x="{w - 20}" y="{h - 6}" font-size="11" fill="{TEXT2}" text-anchor="end">acknowledged messages per second: bar the median run, whiskers the range across runs</text>')
    return svg_doc(w, h, "".join(b), title, subtitle)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="replay-1x")
    ap.add_argument("--title", default="End-to-end latency")
    ap.add_argument("--subtitle", default="from scheduled send to subscriber, 15 measured minutes, both subscribers")
    ap.add_argument("--table", default="latency", choices=["latency", "resources", "saturation"])
    ap.add_argument("--charts", action="store_true", help="also write the charts (docs/img)")
    ap.add_argument("files", nargs="+")
    a = ap.parse_args()
    rs = load(a.files)
    if a.table == "saturation":
        if a.charts:
            with open(os.path.join(ROOT, "docs", "img", f"{a.scenario}-throughput.svg"), "w") as f:
                f.write(throughput_chart(rs, "Throughput at saturation",
                                         "the real-time load's messages as fast as each system takes them; 2 cores for the system, 2 for the client"))
        print(saturation_table(rs))
        return
    if a.table == "resources":
        print(resources_table(rs))
        return
    if not a.charts:
        print(table(rs))
        return
    img = os.path.join(ROOT, "docs", "img")
    os.makedirs(img, exist_ok=True)
    with open(os.path.join(img, f"{a.scenario}-latency.svg"), "w") as f:
        f.write(dot_plot([r for r in rs if r["system"] != "null"], a.title, a.subtitle))
    with open(os.path.join(img, f"{a.scenario}-timeline.svg"), "w") as f:
        f.write(timeline([r for r in rs if r["system"] != "null"], a.title + " over the run",
                         "p99 of each second at subscriber 0, against the scheduled message rate"))
    with open(os.path.join(img, f"{a.scenario}-rate.svg"), "w") as f:
        f.write(rate_chart(rs[0], "Messages per second in the real-time load",
                           "Crypto futures, 50 symbols, 18 minutes: quotes, L2 and trades"))
    print(table(rs))


if __name__ == "__main__":
    main()
