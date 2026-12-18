#!/usr/bin/env python3
"""Render the benchmark charts (SVG) from results.json.

    python3 docs/benchmarks/charts/make_charts.py

Two series, fixed colours: ClarityNxt Observe (slot 1, blue) and Quickwit (slot 2, orange),
validated for colour-vision deficiency in light and dark mode. Values are labelled on every
bar (the orange is below 3:1 contrast on white, so labels are required), and the same numbers
are in the tables of docs/benchmarks/BENCHMARK.md.
"""
import json
import os
from html import escape

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = json.load(open(os.path.join(HERE, "results.json")))

STYLE = """
<style>
  .surface { fill: #ffffff; }
  .t1 { fill: #191919; font: 600 15px system-ui, -apple-system, Segoe UI, sans-serif; }
  .t2 { fill: #666666; font: 12px system-ui, -apple-system, Segoe UI, sans-serif; }
  .lbl { fill: #191919; font: 12px system-ui, -apple-system, Segoe UI, sans-serif; }
  .val { fill: #191919; font: 600 11px system-ui, -apple-system, Segoe UI, sans-serif; }
  .grid { stroke: #e6e6e6; stroke-width: 1; }
  .axis { stroke: #b3b3b3; stroke-width: 1; }
  .s1 { fill: #257de0; } .s2 { fill: #f47230; }
  @media (prefers-color-scheme: dark) {
    .surface { fill: #191919; }
    .t1, .lbl, .val { fill: #efefef; }
    .t2 { fill: #9c9c9c; }
    .grid { stroke: #2e2e2e; } .axis { stroke: #5c5c5c; }
    .s1 { fill: #338ced; } .s2 { fill: #e76624; }
  }
</style>"""

SERIES = [("ours", "ClarityNxt Observe", "s1"), ("quickwit", "Quickwit 0.9.3", "s2")]


def bar(x, y, w, h, cls):
    """Horizontal bar, rounded at the data end only (4 px), anchored at the baseline x."""
    r = min(4, w / 2, h / 2)
    if w <= 0:
        return ""
    return (f'<path class="{cls}" d="M{x},{y} H{x + w - r} Q{x + w},{y} {x + w},{y + r} '
            f'V{y + h - r} Q{x + w},{y + h} {x + w - r},{y + h} H{x} Z"/>')


def nice_max(v):
    for m in (10, 20, 25, 50, 100, 150, 200, 250, 300, 400, 500, 750, 1000, 1500, 2000, 2500, 5000):
        if v <= m:
            return m
    return v


def grouped_bars(title, subtitle, rows, unit, fmt, path, note):
    """rows: [(label, {"ours": v, "quickwit": v})]. One axis, linear, starting at zero."""
    W, left, right, top = 760, 250, 70, 92
    bar_h, gap, group_gap = 12, 2, 14
    group_h = 2 * bar_h + gap
    H = top + len(rows) * (group_h + group_gap) + 56
    vmax = nice_max(max(v for _, vals in rows for v in vals.values()))
    plot_w = W - left - right
    sx = lambda v: plot_w * v / vmax
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
           f'aria-label="{escape(title)}">', STYLE, f'<rect class="surface" width="{W}" height="{H}" rx="8"/>',
           f'<text class="t1" x="24" y="32">{escape(title)}</text>',
           f'<text class="t2" x="24" y="52">{escape(subtitle)}</text>']
    # legend (always present for two series)
    lx = 24
    for _, name, cls in SERIES:
        out.append(f'<rect class="{cls}" x="{lx}" y="64" width="12" height="12" rx="3"/>')
        out.append(f'<text class="t2" x="{lx + 18}" y="74">{escape(name)}</text>')
        lx += 18 + 8 * len(name) + 24
    # grid + axis
    ticks = 5
    for i in range(ticks + 1):
        v = vmax * i / ticks
        x = left + sx(v)
        out.append(f'<line class="grid" x1="{x}" y1="{top - 6}" x2="{x}" y2="{H - 44}"/>')
        out.append(f'<text class="t2" x="{x}" y="{H - 28}" text-anchor="middle">{fmt(v)}</text>')
    out.append(f'<line class="axis" x1="{left}" y1="{top - 6}" x2="{left}" y2="{H - 44}"/>')
    out.append(f'<text class="t2" x="{left + plot_w / 2}" y="{H - 10}" text-anchor="middle">{escape(unit)}</text>')
    y = top
    for label, vals in rows:
        out.append(f'<text class="lbl" x="{left - 12}" y="{y + group_h / 2 + 4}" text-anchor="end">{escape(label)}</text>')
        for i, (key, _, cls) in enumerate(SERIES):
            by = y + i * (bar_h + gap)
            v = vals[key]
            out.append(bar(left, by, max(sx(v), 1.5), bar_h, cls))
            out.append(f'<text class="val" x="{left + max(sx(v), 1.5) + 6}" y="{by + bar_h - 2}">{fmt(v)}</text>')
        y += group_h + group_gap
    if note:
        out.append(f'<text class="t2" x="24" y="{H - 28}">{escape(note)}</text>')
    out.append("</svg>")
    open(os.path.join(HERE, path), "w").write("\n".join(out))


q = DATA["queries"]
grouped_bars("Query latency, warm (lower is better)",
             "50M logs, 3 × m7g.2xlarge, data on S3: same hardware, same data, same queries",
             [(r["name"], {"ours": r["ours_ms"], "quickwit": r["quickwit_ms"]}) for r in q],
             "milliseconds (median of 5 warm runs)", lambda v: f"{v:g} ms" if v else "0", "latency.svg", "")

print("wrote latency.svg")
