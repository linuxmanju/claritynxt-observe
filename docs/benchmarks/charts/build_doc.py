#!/usr/bin/env python3
"""Fill BENCHMARK.template.md from results.json and render the charts.

    python3 docs/benchmarks/charts/build_doc.py
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.dirname(HERE)
d = json.load(open(os.path.join(HERE, "results.json")))


def ms(v):
    return f"{v:g} ms"


rows, wins = [], 0
for q in d["queries"]:
    ours, qw = q["ours_ms"], q["quickwit_ms"]
    win = ours < qw
    wins += win
    o, w = (f"**{ms(ours)}**", ms(qw)) if win else (ms(ours), f"**{ms(qw)}**")
    rows.append(f"| {q['name']} | {q['question']} | {o} | {w} |")


text = open(os.path.join(BENCH, "BENCHMARK.template.md")).read()
for k, v in {
    "WINS": str(wins), "LOSSES": str(len(d["queries"]) - wins),
    "QUERY_ROWS": "\n".join(rows),
    "OURS_INGEST": d["ingest"]["ours"], "OURS_FOLD": d["ingest"]["ours_fold"],
}.items():
    text = text.replace("{{" + k + "}}", v)
if "{{" in text:
    sys.exit("unfilled placeholders: " + text[text.index("{{"):text.index("{{") + 40])
open(os.path.join(BENCH, "BENCHMARK.md"), "w").write(text)
subprocess.run([sys.executable, os.path.join(HERE, "make_charts.py")], check=True)
print(f"wrote BENCHMARK.md ({wins} of {len(d['queries'])} wins)")
