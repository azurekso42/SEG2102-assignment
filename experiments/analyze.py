"""Aggregate results/final into summary.json and paper figures (paper/fig*.png).

Statistics: per configuration, metrics are computed per repetition, then reported as mean +/- standard deviation
across repetitions. Arms of one repetition replay the same query sequences, so arms are compared with paired t-tests,
Holm-corrected within each family (one experiment, one pair of arms, one metric).
Usage: python -I experiments/analyze.py
"""
import csv
import json
import math
import re
import pathlib
import statistics as st
from collections import defaultdict

from scipy.stats import ttest_rel

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = pathlib.Path(__file__).resolve().parent.parent
RES = ROOT / "results" / "final"
FIG = ROOT / "paper" / "figures"
FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({"font.family": "Times New Roman", "font.size": 8, "axes.titlesize": 8, "axes.labelsize": 8,
                     "legend.fontsize": 7, "xtick.labelsize": 7, "ytick.labelsize": 7, "figure.dpi": 300,
                     "axes.spines.top": False, "axes.spines.right": False})
ARMS = {"original": ("Original", "#7f7f7f", "s"), "gapfix": ("Original + gap fix", "#ff7f0e", "^"), "shared": ("Shared L2 (ours)", "#1f77b4", "o")}
W1 = 3.4  # IEEE column width in inches


def p95(v):
    v = sorted(v)
    return v[max(0, math.ceil(0.95 * len(v)) - 1)]


def ms(xs):
    return (st.mean(xs), st.stdev(xs) if len(xs) > 1 else 0.0)


def rows(exp, name="queries"):
    return list(csv.DictReader(open(RES / exp / f"{name}.csv")))


def label(r):
    """'e2-shared-r3' -> ('shared', 3)"""
    _, arm, rep = r["label"].split("-")
    return arm, int(rep[1:])


def per_rep(rs, key):
    """{config: {metric: [value of repetition 1, 2, ...]}}; summary.csv columns are joined by per_run()."""
    g = defaultdict(list)
    for r in rs:
        g[(key(r), label(r)[1])].append(r)
    out = defaultdict(lambda: defaultdict(list))
    for (k, _), q in sorted(g.items(), key=lambda kv: kv[0][1]):
        col = lambda c: [float(x[c]) for x in q]
        o = out[k]
        o["mean"].append(st.mean(col("latency_ms")))
        o["p95"].append(p95(col("latency_ms")))
        o["resp"].append(st.mean(col("response_ms")))
        o["resp_p95"].append(p95(col("response_ms")))
        o["db"].append(st.mean(col("io_points")) + st.mean(col("prefetch_points")))
        o["io"].append(st.mean(col("io_points")))
        o["redis"].append(st.mean(col("redis_ms")))
        o["l2"].append(st.mean(col("l2_spans")))
        o["err"].append(max(col("error")))
        o["stale_checked"].append(sum(col("stale_checked")))
        o["stale"].append(sum(col("stale")))
        first = [float(x["response_ms"]) for x in q if x["query"] == "0"]
        o["first"].append(st.mean(first))
    return out


def per_run(rs, key, out):
    for r in sorted(rs, key=lambda r: label(r)[1]):
        for c in ["spans_written", "spans_refused", "bytes_written", "bytes_read", "redis_mem_delta_bytes"]:
            out[key(r)][c].append(float(r[c]))


R = {}  # raw per-repetition values
for exp, key in [("e2", lambda r: f"{r['users']}|{label(r)[0]}"), ("e3", lambda r: label(r)[0]),
                 ("e4", lambda r: f"{r['table']}|{label(r)[0]}"), ("e5", lambda r: label(r)[0]), ("e6", lambda r: label(r)[0])]:
    R[exp] = per_rep(rows(exp), key)
    per_run(rows(exp, "summary"), key, R[exp])
for a in ARMS:  # shared design points: 16M points with 8 users
    R["e4"][f"synthetic16m|{a}"] = R["e6"][a] = R["e2"][f"8|{a}"]

S = {exp: {k: {m: ms(v) for m, v in d.items()} | {"reps": len(d["mean"]), "err_max": max(d["err"])} for k, d in e.items()} for exp, e in R.items()}


def holm(ps):
    """Holm step-down adjusted p-values, same order as the input."""
    out, run = [0.0] * len(ps), 0.0
    for rank, i in enumerate(sorted(range(len(ps)), key=ps.__getitem__)):
        run = max(run, min(1.0, (len(ps) - rank) * ps[i]))
        out[i] = run
    return out


assert [round(p, 3) for p in holm([0.01, 0.04, 0.03])] == [0.03, 0.06, 0.06]


def paired(a, b):
    assert len(a) == len(b)
    return 1.0 if a == b else float(ttest_rel(a, b).pvalue)  # identical samples: no difference


# S["tests"]["e2|16|shared:gapfix"]["db"] = adjusted p-value
S["tests"] = defaultdict(dict)
FAMILIES = [("e2", [f"{u}|" for u in (1, 2, 4, 8, 16)], [("shared", "gapfix"), ("shared", "original"), ("gapfix", "original")]),
            ("e4", [f"synthetic{t}|" for t in ("1m", "4m", "16m", "64m")], [("shared", "gapfix"), ("shared", "original"), ("gapfix", "original")]),
            ("e3", [""], [("shared", "gapfix"), ("shared", "original")]),
            ("e5", [""], [("interval", "flush"), ("interval", "original"), ("interval", "gapfix")]),
            ("e6", [""], [("private", "gapfix"), ("readonly", "gapfix"), ("readonly", "shared"), ("nofix", "original"), ("nofix", "shared")])]
for exp, prefixes, pairs in FAMILIES:
    for a, b in pairs:
        for m in ["mean", "p95", "resp", "db", "first"]:
            for pre, p in zip(prefixes, holm([paired(R[exp][pre + a][m], R[exp][pre + b][m]) for pre in prefixes])):
                S["tests"][f"{exp}|{pre}{a}:{b}"][m] = p

# ---------------------------------------------------------------- E1 reproduction (authors' runner)
e1 = defaultdict(lambda: defaultdict(list))
for d in sorted((RES / "e1" / "timeQueries" / "influx").glob("*")):
    for run in sorted(d.glob("run_*")):
        for m in ["minMax", "m4", "raw"]:
            f = run / f"{m}Results" / "results.csv"
            if not f.exists():
                continue
            lat = [float(r["Time (sec)"]) * 1000 for r in csv.DictReader(open(f))]
            if len(lat) < 2:
                continue
            e1[f"{d.name}|{m}"]["mean"].append(st.mean(lat))
            e1[f"{d.name}|{m}"]["p95"].append(p95(lat))
S["e1"] = {k: {m: ms(v) for m, v in d.items()} | {"reps": len(d["mean"])} for k, d in e1.items()}

chk = list(csv.DictReader(open(RES.parent / "security" / "checks.csv")))
crc = next(c["detail"] for c in chk if c["result"] == "INFO")
chk = [c for c in chk if c["result"] != "INFO"]
S["security"] = {"total": len(chk), "passed": sum(c["result"] == "PASS" for c in chk), "rows": chk,
                 "crc": dict(zip(["bytes", "decode_us", "crc_us", "crc_pct"], map(float, re.findall(r"=?\(?([\d.]+)(?:B|us|%)", crc))))}

json.dump(S, open(RES / "summary.json", "w"), indent=1)


# ---------------------------------------------------------------- figures
def save(fig, name):
    fig.tight_layout(pad=0.3)
    fig.savefig(FIG / name, dpi=300)
    plt.close(fig)


tables = ["synthetic1m", "synthetic4m", "synthetic16m", "synthetic64m"]
sizes = [1, 4, 16, 64]

fig, ax = plt.subplots(figsize=(W1, 1.9))
for m, mk, lab in [("minMax", "o", "MinMaxCache"), ("m4", "s", "M4"), ("raw", "^", "Raw cache")]:
    v = [S["e1"][f"{t}|{m}"]["mean"] for t in tables]
    ax.errorbar(sizes, [a for a, _ in v], yerr=[b for _, b in v], marker=mk, ms=3, capsize=2, lw=1, label=lab)
ax.set_xscale("log", base=2); ax.set_yscale("log")
ax.set_xticks(sizes); ax.set_xticklabels(["1M", "4M", "16M", "64M"])
ax.set_xlabel("Dataset size (points)"); ax.set_ylabel("Mean query latency (ms)")
ax.legend(frameon=False); ax.grid(alpha=.3, lw=.4)
save(fig, "fig2_reproduction.png")


def lines(exp, xs, keys, ticks, xlabel, name):
    """Mean latency (left) and database points (right, log scale) for the three arms."""
    fig, axs = plt.subplots(1, 2, figsize=(W1, 1.95))
    for a, (lab, c, mk) in ARMS.items():
        for ax, m in zip(axs, ["mean", "db"]):
            v = [S[exp][f"{k}|{a}"][m] for k in keys]
            ax.errorbar(xs, [x for x, _ in v], yerr=[x for _, x in v], color=c, marker=mk, ms=3, capsize=2, lw=1, label=lab)
    for ax, lab in zip(axs, ["Mean latency (ms)", "DB points / query"]):
        ax.set_xscale("log", base=2); ax.set_xticks(xs); ax.set_xticklabels(ticks)
        ax.set_xlabel(xlabel); ax.set_ylabel(lab); ax.grid(alpha=.3, lw=.4)
    axs[0].set_ylim(bottom=0); axs[1].set_yscale("log")
    axs[1].set_yticks([500, 1000, 2000, 5000]); axs[1].yaxis.set_major_formatter("{x:.0f}"); axs[1].yaxis.set_minor_formatter("")
    fig.legend(*axs[0].get_legend_handles_labels(), loc="upper center", ncol=3, frameon=False, fontsize=6.5, columnspacing=1)
    fig.tight_layout(pad=0.3, rect=(0, 0, 1, .92))
    fig.savefig(FIG / name, dpi=300)
    plt.close(fig)


lines("e2", [1, 2, 4, 8, 16], [1, 2, 4, 8, 16], [1, 2, 4, 8, 16], "Concurrent users", "fig3_multiuser.png")
lines("e4", sizes, tables, ["1M", "4M", "16M", "64M"], "Dataset size (points)", "fig4_scale.png")

order = {"original": ("Original", "#7f7f7f"), "gapfix": ("+ gap fix", "#ff7f0e"), "none": ("L2, no inval.", "#d62728"),
         "flush": ("L2, full flush", "#9467bd"), "interval": ("L2, interval", "#1f77b4")}
colors = [c for _, c in order.values()]
fig, axs = plt.subplots(1, 2, figsize=(W1, 1.75))
rate = [100 * S["e5"][k]["stale"][0] / S["e5"][k]["stale_checked"][0] for k in order]
for x, r in enumerate(rate):
    axs[0].text(x, r + 1, f"{r:.0f}", ha="center", fontsize=6)
axs[0].bar(range(len(order)), rate, color=colors)
axs[0].set_ylabel("Stale answers (%)")
db = [S["e5"][k]["db"] for k in order]
axs[1].bar(range(len(order)), [a for a, _ in db], yerr=[b for _, b in db], capsize=1.5, color=colors, error_kw={"lw": .6})
axs[1].set_ylabel("DB points / query")
for ax in axs:
    ax.set_xticks(range(len(order))); ax.set_xticklabels([n for n, _ in order.values()], rotation=35, ha="right"); ax.grid(axis="y", alpha=.3, lw=.4)
save(fig, "fig5_updates.png")

for exp in ["e2", "e3", "e4", "e5", "e6"]:
    print(f"\n{exp:18}{'mean':>12}{'p95':>13}{'resp':>12}{'db':>14}{'first':>13}{'redis':>6}{'readMB':>8}{'refused':>8}{'err':>7}  n")
    for k, d in S[exp].items():
        c = lambda m: f"{d[m][0]:.1f}±{d[m][1]:.1f}"
        print(f"{k:18}{c('mean'):>12}{c('p95'):>13}{c('resp'):>12}{c('db'):>14}{c('first'):>13}{d['redis'][0]:6.1f}{d['bytes_read'][0]/1e6:8.1f}{d['spans_refused'][0]:8.1f}{d['err'][0]:7.3f}  {d['reps']}")
print()
for k, d in S["tests"].items():
    print(f"{k:32}" + "  ".join(f"{m}={p:.4f}" for m, p in d.items()))
