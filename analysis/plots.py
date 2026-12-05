"""Plots for the report from abpbench results (IMPLEMENTATION_PLAN.md §4.9).

    python analysis/plots.py bench/results/<run>            # one matrix run
    python analysis/plots.py bench/results/a bench/results/b # several, merged
    python analysis/plots.py bench/results/<run> --out analysis/figures

Reads every exp<N>.jsonl (not the .hist.jsonl files), keeps the runs that
passed their checks, takes the median over repeats with min/max error bars,
and writes one PNG per figure plus summary.csv, the table behind them.

Experiments are identified by the tag exp=N that run_matrix.sh sets.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm  # noqa: E402

# ---------------------------------------------------------------- style

# Colour follows the entity, in a fixed order, never cycled. The palette was
# checked for colour-vision deficiencies; three slots are light on white, so
# every series also has its own marker and a legend.
SERIES = {
    "abp": ("ABP", "#257de0", "o"),
    "h1": ("HTTP/1.1 (pool 6)", "#f47230", "s"),
    "h2c": ("HTTP/2 cleartext", "#00b894", "^"),
    "h2": ("HTTP/2 TLS", "#f2a600", "D"),
    "abp-noprio": ("ABP, priority off", "#ee7fac", "v"),
    "abp-nolowat": ("ABP, LOWAT off", "#008a17", "P"),
    "abp-noprio-nolowat": ("ABP, priority and LOWAT off", "#6a4ce2", "X"),
    "abp-json": ("ABP, JSON codec", "#ec4647", "h"),
}
NEUTRAL = "#9c9c9c"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e6e6e6"

plt.rcParams.update({
    "figure.dpi": 150,
    "savefig.dpi": 150,
    "font.size": 10,
    "axes.edgecolor": GRID,
    "axes.labelcolor": TEXT,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.titlelocation": "left",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "xtick.color": TEXT_2,
    "ytick.color": TEXT_2,
    "legend.frameon": False,
    "lines.linewidth": 2,
    "lines.markersize": 6,
})


def style(server: str) -> tuple[str, str, str]:
    return SERIES.get(server, (server, NEUTRAL, "o"))


# ---------------------------------------------------------------- loading

def load(paths: list[Path]) -> pd.DataFrame:
    """Every result line under paths, flattened into one row per run."""
    files: list[Path] = []
    for p in paths:
        if p.is_dir():
            files += sorted(f for f in p.rglob("*.jsonl") if not f.name.endswith(".hist.jsonl"))
        elif p.suffix == ".jsonl":
            files.append(p)
    rows = []
    for f in files:
        with f.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    if not rows:
        sys.exit(f"no results found under {', '.join(map(str, paths))}")
    df = pd.json_normalize(rows)
    df.columns = [c.replace("metrics.", "").replace("params.", "p.").replace("tags.", "t.") for c in df.columns]
    for c in ["t.exp", "t.rtt", "t.loss", "t.c", "t.payload", "t.bulk", "t.pool", "t.rep", "t.rate"]:
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    bad = df[~df["ok"]]
    if len(bad):
        print(f"skipping {len(bad)} failed runs:", file=sys.stderr)
        for _, r in bad.iterrows():
            print(f"  exp {r.get('t.exp')} {r.get('t.server')}: {'; '.join(r['failures'])}", file=sys.stderr)
    return df[df["ok"]].copy()


def agg(df: pd.DataFrame, keys: list[str], value: str) -> pd.DataFrame:
    """Median over repeats, with min and max, per configuration."""
    g = df.groupby(keys, dropna=False)[value]
    out = g.agg(["median", "min", "max", "count"]).reset_index()
    return out.rename(columns={"median": value, "min": value + "_min", "max": value + "_max", "count": "n"})


def errbars(d: pd.DataFrame, value: str) -> np.ndarray:
    return np.vstack([d[value] - d[value + "_min"], d[value + "_max"] - d[value]])


def lines(ax, d: pd.DataFrame, x: str, value: str, series: str = "t.server", label_suffix: str = "", **kw):
    for s, part in d.groupby(series, sort=False):
        part = part.sort_values(x)
        name, color, marker = style(str(s))
        ax.errorbar(part[x], part[value], yerr=errbars(part, value), color=color, marker=marker,
                    label=name + label_suffix, capsize=3, elinewidth=1, markeredgecolor="white",
                    markeredgewidth=1, **kw)


def legend_right(ax):
    """Legend outside the plot, to the right, so it never covers data."""
    ax.legend(loc="upper left", bbox_to_anchor=(1.02, 1), borderaxespad=0)


def legend_below(ax, ncol: int = 3):
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=ncol, fontsize=8)


def save(fig, out: Path, name: str, written: list[str]):
    fig.tight_layout()
    path = out / f"{name}.png"
    fig.savefig(path)
    plt.close(fig)
    written.append(str(path))


def note(ax, text: str):
    ax.text(0, -0.22, text, transform=ax.transAxes, fontsize=8, color=TEXT_2, va="top")


# ---------------------------------------------------------------- figures

def exp1(df, out, written, table):
    d = df[(df["t.exp"] == 1)]
    if d.empty:
        return
    main = d[d["t.pool"].isna()]
    sens = d[d["t.pool"].notna()].copy()
    sens["t.server"] = sens["t.pool"].map(lambda p: "h1 pool " + ("unbounded" if p < 0 else str(int(p))))

    for value, ylabel, name, title in [
        ("tasks_per_s", "tasks per second", "exp1_throughput_vs_concurrency", "Throughput vs concurrency (1 KB echo, no netem)"),
        ("latency_us.p99", "p99 latency (ms)", "exp1_p99_vs_concurrency", "p99 latency vs concurrency (1 KB echo, no netem)"),
    ]:
        fig, ax = plt.subplots(figsize=(9, 4.2))
        a = agg(main, ["t.server", "t.c"], value)
        b = agg(sens, ["t.server", "t.c"], value) if not sens.empty else None
        scale = 1e-3 if value.startswith("latency") else 1
        for t in [a] + ([b] if b is not None else []):
            for c in [value, value + "_min", value + "_max"]:
                t[c] = t[c] * scale
        lines(ax, a, "t.c", value)
        if b is not None:
            # Sensitivity runs: the h1 colour, told apart by line style and
            # marker, not by colour.
            looks = {"h1 pool 1": (":", "s"), "h1 pool unbounded": ("--", "D")}
            for s, part in b.groupby("t.server"):
                part = part.sort_values("t.c")
                ls, mk = looks.get(s, ("-.", "s"))
                ax.errorbar(part["t.c"], part[value], yerr=errbars(part, value), color=style("h1")[1],
                            linestyle=ls, marker=mk, markerfacecolor="white", label=s + " (sensitivity)", capsize=3)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("concurrent tasks")
        ax.set_ylabel(ylabel)
        ax.set_title(title)
        legend_right(ax)
        save(fig, out, name, written)
        table.append(a.assign(experiment=1, metric=value))


def exp2(df, out, written, table):
    d = df[df["t.exp"] == 2]
    if d.empty:
        return
    a = agg(d, ["t.server", "t.payload", "t.kind"], "wire.bytes_per_task")
    r = agg(d, ["t.server", "t.payload", "t.kind"], "wire.overhead_ratio")
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2), sharey=True)
    for ax, kind in zip(axes, ["text", "binary"]):
        lines(ax, a[a["t.kind"] == kind], "t.payload", "wire.bytes_per_task")
        ax.plot([64, 1 << 20], [128, 2 << 20], color=NEUTRAL, linestyle=":", linewidth=1, label="payload only (2 × size)")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("payload (bytes, each direction)")
        ax.set_title(f"Bytes on the wire per echo task, {kind}")
    lo = a["wire.bytes_per_task_min"].min()
    axes[0].set_ylim(bottom=min(lo, 128) * 0.6)
    axes[0].set_ylabel("bytes per task (both directions)")
    legend_right(axes[1])
    save(fig, out, "exp2_bytes_per_task_vs_payload", written)

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2), sharey=True)
    for ax, kind in zip(axes, ["text", "binary"]):
        lines(ax, r[r["t.kind"] == kind], "t.payload", "wire.overhead_ratio")
        ax.axhline(1, color=NEUTRAL, linewidth=1)
        ax.set_xscale("log")
        ax.set_xlabel("payload (bytes, each direction)")
        ax.set_title(f"Overhead ratio (wire / payload), {kind}")
    axes[0].set_ylabel("wire bytes / payload bytes")
    legend_right(axes[1])
    save(fig, out, "exp2_overhead_ratio_vs_payload", written)
    table += [a.assign(experiment=2, metric="wire.bytes_per_task"), r.assign(experiment=2, metric="wire.overhead_ratio")]


def heatmap_ratio(ax, piv: pd.DataFrame, title: str):
    # Diverging: blue where ABP is faster (ratio < 1), red where slower,
    # neutral gray at 1. Log scale so 0.5 and 2 sit symmetrically.
    cmap = LinearSegmentedColormap.from_list("abp", ["#1757ac", "#84b9f3", "#efefef", "#f39c9c", "#b3261e"])
    vals = piv.to_numpy(dtype=float)
    lo = np.nanmin(vals) if np.isfinite(vals).any() else 0.5
    hi = np.nanmax(vals) if np.isfinite(vals).any() else 2
    span = max(abs(math.log(max(lo, 1e-3))), abs(math.log(max(hi, 1e-3))), math.log(1.25))
    norm = TwoSlopeNorm(0, -span, span)
    im = ax.imshow(np.log(vals), cmap=cmap, norm=norm, aspect="auto")
    ax.set_xticks(range(len(piv.columns)), [f"{c:g}%" for c in piv.columns])
    ax.set_yticks(range(len(piv.index)), [f"{int(i)} ms" for i in piv.index])
    ax.set_xlabel("loss per direction")
    ax.set_ylabel("RTT")
    ax.grid(False)
    for (i, j), v in np.ndenumerate(vals):
        if np.isfinite(v):
            # White text on dark cells, dark text on light ones.
            r, g, b, _ = cmap(norm(math.log(v)))
            dark = 0.2126 * r + 0.7152 * g + 0.0722 * b < 0.5
            ax.text(j, i, f"{v:.2f}", ha="center", va="center", fontsize=8, color="white" if dark else TEXT)
    ax.set_title(title)
    return im


def exp3(df, out, written, table):
    d = df[df["t.exp"] == 3]
    if d.empty:
        return
    a = agg(d, ["t.server", "t.rtt", "t.loss"], "latency_us.p99")
    table.append(a.assign(experiment=3, metric="latency_us.p99"))
    abp = a[a["t.server"] == "abp"].set_index(["t.rtt", "t.loss"])["latency_us.p99"]
    others = [s for s in ["h2c", "h2", "h1"] if s in set(a["t.server"])]
    if abp.empty or not others:
        return
    fig, axes = plt.subplots(1, len(others), figsize=(5 * len(others), 4))
    axes = np.atleast_1d(axes)
    for ax, other in zip(axes, others):
        o = a[a["t.server"] == other].set_index(["t.rtt", "t.loss"])["latency_us.p99"]
        ratio = (abp / o).dropna().unstack("t.loss").sort_index()
        heatmap_ratio(ax, ratio, f"p99 latency, ABP / {style(other)[0]}")
    note(axes[0], "Below 1 (blue): ABP faster. 1 KB echo, 100 concurrent tasks. Median over repeats.")
    save(fig, out, "exp3_p99_ratio_heatmap", written)

    fig, ax = plt.subplots(figsize=(7, 4.2))
    mid = sorted(a["t.rtt"].unique())[len(a["t.rtt"].unique()) // 2]
    p = a[a["t.rtt"] == mid].copy()
    for c in ["latency_us.p99", "latency_us.p99_min", "latency_us.p99_max"]:
        p[c] = p[c] / 1e3
    lines(ax, p, "t.loss", "latency_us.p99")
    ax.set_xlabel("loss per direction (%)")
    ax.set_ylabel("p99 latency (ms)")
    ax.set_title(f"p99 latency vs loss at {mid:g} ms RTT (TCP head-of-line blocking)")
    legend_right(ax)
    save(fig, out, "exp3_p99_vs_loss", written)


def exp4(df, out, written, table):
    d = df[df["t.exp"] == 4]
    if d.empty or "ttfb_us.p50" not in d:
        return
    for q in ["p50", "p99"]:
        col = f"ttfb_us.{q}"
        a = agg(d, ["t.server", "t.rtt", "t.loss"], col)
        table.append(a.assign(experiment=4, metric=col))
        losses = sorted(a["t.loss"].unique())
        pick = [losses[0], losses[-1]] if len(losses) > 1 else losses
        fig, axes = plt.subplots(1, len(pick), figsize=(5 * len(pick), 4), sharey=True)
        axes = np.atleast_1d(axes)
        for ax, loss in zip(axes, pick):
            p = a[a["t.loss"] == loss].copy()
            for c in [col, col + "_min", col + "_max"]:
                p[c] = p[c] / 1e3
            lines(ax, p, "t.rtt", col)
            ax.set_xlabel("RTT (ms)")
            ax.set_title(f"TTFB {q} vs RTT, loss {loss:g}%")
        axes[0].set_ylabel(f"time to first token, {q} (ms)")
        legend_right(axes[-1])
        save(fig, out, f"exp4_ttfb_{q}_vs_rtt", written)


def exp5(df, out, written, table):
    d = df[df["t.exp"] == 5]
    if d.empty:
        return
    d = d.copy()
    d["t.variant"] = d.get("t.variant", d["t.server"])
    order = ["abp", "abp-noprio", "abp-nolowat", "abp-noprio-nolowat", "h2c", "h2", "h1"]
    for bulk in sorted(b for b in d["t.bulk"].dropna().unique() if b > 0):
        part = d[(d["t.bulk"] == bulk) & (d["t.variant"] != "reference")]
        ref = d[(d["t.variant"] == "reference")]
        for q in ["p50", "p99"]:
            col = f"latency_us.{q}"
            a = agg(part, ["t.server", "t.loss"], col)
            r = agg(ref, ["t.server", "t.loss"], col) if not ref.empty else None
            table.append(a.assign(experiment=5, metric=col, bulk=bulk))
            losses = sorted(a["t.loss"].unique())
            servers = [s for s in order if s in set(a["t.server"])]
            fig, ax = plt.subplots(figsize=(9, 5))
            width = 0.8 / max(len(servers), 1)
            for i, s in enumerate(servers):
                p = a[a["t.server"] == s].set_index("t.loss").reindex(losses)
                x = np.arange(len(losses)) + (i - (len(servers) - 1) / 2) * width
                name, color, _ = style(s)
                ax.bar(x, p[col] / 1e3, width, color=color, edgecolor="white", linewidth=2, label=name,
                       yerr=errbars(p, col) / 1e3, capsize=2, error_kw={"elinewidth": 1})
            if r is not None and not r.empty:
                rr = r[r["t.server"] == "abp"].set_index("t.loss").reindex(losses)
                ax.scatter(np.arange(len(losses)), rr[col] / 1e3, marker="_", s=900, color=TEXT, zorder=5,
                           label="ABP probes without background load")
            ax.set_xticks(np.arange(len(losses)), [f"loss {lo:g}%" for lo in losses])
            ax.set_ylabel(f"urgent probe latency, {q} (ms)")
            ax.set_title(f"Experiment 5: 1 KB urgent probes behind {int(bulk)} bulk streams (50 ms RTT, 20 Mbit/s)")
            ax.grid(axis="x", visible=False)
            legend_below(ax, ncol=3)
            save(fig, out, f"exp5_probe_{q}_bulk{int(bulk)}", written)
        if "background.payload_mb_per_s" in part:
            a = agg(part, ["t.server", "t.loss"], "background.payload_mb_per_s")
            table.append(a.assign(experiment=5, metric="background.payload_mb_per_s", bulk=bulk))


def exp6(df, out, written, table):
    d = df[df["t.exp"] == 6]
    if d.empty:
        return
    d = d.copy()
    # Overhead as a percentage of the payload, on a log axis: it runs from
    # tens of percent at 64 B to a fraction of a percent at 256 KB, and both
    # ends matter. (Bytes per task span four orders of magnitude and would
    # hide the codec differences.)
    d["overhead_pct"] = (d["wire.overhead_ratio"] - 1) * 100
    for value, ylabel, fname in [
        ("overhead_pct", "protocol overhead (% of payload)", "exp6_codec_overhead"),
        ("latency_us.p50", "p50 latency (µs)", "exp6_codec_latency"),
    ]:
        a = agg(d, ["t.server", "t.payload"], value)
        table.append(a.assign(experiment=6, metric=value))
        sizes = sorted(a["t.payload"].unique())
        servers = [s for s in ["abp", "abp-json", "h2c"] if s in set(a["t.server"])]
        fig, ax = plt.subplots(figsize=(8, 4.2))
        width = 0.8 / len(servers)
        for i, s in enumerate(servers):
            p = a[a["t.server"] == s].set_index("t.payload").reindex(sizes)
            x = np.arange(len(sizes)) + (i - (len(servers) - 1) / 2) * width
            name, color, _ = style(s)
            label = {"abp": "ABP + MessagePack", "abp-json": "ABP + JSON", "h2c": "HTTP/2 + JSON"}.get(s, name)
            ax.bar(x, p[value], width, color=color, edgecolor="white", linewidth=2, label=label,
                   yerr=errbars(p, value), capsize=2, error_kw={"elinewidth": 1})
        ax.set_xticks(np.arange(len(sizes)), [f"{int(s):,} B".replace(",", " ") for s in sizes])
        ax.set_yscale("log")
        ax.set_ylabel(ylabel)
        ax.set_title("Experiment 6: codec ablation (text payload, echo, 10 concurrent)")
        ax.grid(axis="x", visible=False)
        legend_right(ax)
        note(ax, "Above 8 KiB ABP sends the payload as a raw DATA body, so its codec only touches the small head frame.")
        save(fig, out, fname, written)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", type=Path, help="result directories or .jsonl files")
    ap.add_argument("--out", type=Path, help="output directory (default: <first path>/figures)")
    args = ap.parse_args()
    out = args.out or ((args.paths[0] if args.paths[0].is_dir() else args.paths[0].parent) / "figures")
    out.mkdir(parents=True, exist_ok=True)

    df = load(args.paths)
    written: list[str] = []
    table: list[pd.DataFrame] = []
    for fn in (exp1, exp2, exp3, exp4, exp5, exp6):
        fn(df, out, written, table)
    if table:
        pd.concat(table, ignore_index=True).to_csv(out / "summary.csv", index=False)
        written.append(str(out / "summary.csv"))
    print(f"{len(df)} runs; wrote {len(written)} files to {out}")
    for w in written:
        print("  " + w)


if __name__ == "__main__":
    main()
