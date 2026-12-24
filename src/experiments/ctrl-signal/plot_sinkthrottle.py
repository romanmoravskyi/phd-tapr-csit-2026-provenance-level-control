#!/usr/bin/env python3
"""Two-panel sink-throttle figure: control signals (top) and the actuator's response (bottom).

Reads the *.series.json a Run-SinkThrottle.ps1 run emits (Prometheus query_range results, BOM-free) and
draws a quick figure of that one run. The top panel overlays two signals, process CPU (used by the CPU and
heap controller) and the max non-terminal backpressure (used by the backpressure controller), so their
divergence under the stall is visible on one timeline. Bottom panel is provenanceLevelScore (2=DETAILED, 1=SUMMARY, 0=NONE), the actuator's response.

Usage:
    python plot_sinkthrottle.py results/sinkthrottle-backpressure-provenance-latency-<stamp>.series.json \
        [--meta results/...meta.json] [--out figure.png]

No third-party deps beyond matplotlib.
"""
import argparse, json, sys
from datetime import datetime, timezone


def load_series(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def flatten(series_result):
    """A query_range result -> sorted [(epoch, value)], NaNs dropped, series merged by max.

    Accepts either a list of series (multi-series result) or a single series object: PowerShell's
    ConvertTo-Json emits a bare object, not a 1-element array, when a query returns exactly one series.
    """
    if isinstance(series_result, dict):
        series_result = [series_result]
    by_t = {}
    for s in series_result or []:
        for t, v in s.get("values", []):
            try:
                fv = float(v)
            except (TypeError, ValueError):
                continue
            if fv != fv:  # NaN
                continue
            by_t[float(t)] = max(by_t.get(float(t), fv), fv)
    return sorted(by_t.items())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("series_json")
    ap.add_argument("--meta")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        sys.exit("matplotlib is required: pip install matplotlib")

    raw = load_series(args.series_json)
    meta = load_series(args.meta) if args.meta else {}

    def rel(pairs, t0):
        return [(t - t0) / 60.0 for t, _ in pairs], [v for _, v in pairs]

    cpu = flatten(raw.get("cpu_tm_pct"))
    bp = flatten(raw.get("bp_max_ms"))
    lvl = flatten(raw.get("prov_level"))
    all_t = [t for t, _ in cpu + bp + lvl]
    if not all_t:
        sys.exit("no data points in " + args.series_json)
    t0 = min(all_t)

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(10, 6), sharex=True, height_ratios=[2, 1])

    # top: the two control signals, dual y-axis (CPU % left, backpressure ratio right)
    x, y = rel(cpu, t0)
    ax1.plot(x, y, color="tab:red", label="process CPU % (CPU and heap controller signal)")
    ax1.set_ylabel("CPU %", color="tab:red")
    ax1.tick_params(axis="y", labelcolor="tab:red")
    ax1.set_ylim(0, 100)

    axr = ax1.twinx()
    xb, yb = rel(bp, t0)
    axr.plot(xb, [v / 1000.0 for v in yb], color="tab:blue", label="max backpressure ratio (backpressure controller signal)")
    axr.set_ylabel("backpressure ratio", color="tab:blue")
    axr.tick_params(axis="y", labelcolor="tab:blue")
    axr.set_ylim(0, 1.02)
    axr.axhline(0.30, ls=":", color="tab:blue", alpha=0.4)
    axr.axhline(0.50, ls="--", color="tab:blue", alpha=0.4)

    # bottom: the actuator
    xl, yl = rel(lvl, t0)
    ax2.step(xl, yl, where="post", color="tab:green")
    ax2.set_yticks([0, 1, 2])
    ax2.set_yticklabels(["NONE", "SUMMARY", "DETAILED"])
    ax2.set_ylim(-0.2, 2.2)
    ax2.set_xlabel("minutes from run start")
    ax2.set_ylabel("provenance level")

    title = "sink-throttle"
    if meta:
        title = f"{meta.get('arm', meta.get('job_type',''))} | latency {meta.get('latency_ms','?')} ms"
        a = meta.get("phases_min", {})
        if a:
            # The stall band is drawn at NOMINAL phase minutes from the first sample (about run start). It can
            # be a few seconds off the exact toxic on/off instants (settling skew). Cosmetic only; the
            # signal traces themselves are the ground truth for when the stall took effect.
            b0 = a.get("a", 0)
            b1 = b0 + a.get("b", 0)
            for ax in (ax1, ax2):
                ax.axvspan(b0, b1, color="grey", alpha=0.12)  # the stall window
    ax1.set_title(title)

    # only the two data lines carry real labels; the threshold axhlines start with '_' and are skipped
    lines = [ln for ln in ax1.get_lines() + axr.get_lines() if not ln.get_label().startswith("_")]
    ax1.legend(lines, [ln.get_label() for ln in lines], loc="upper left", fontsize=8)

    out = args.out or args.series_json.rsplit(".", 2)[0] + ".png"
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    print("wrote", out)


if __name__ == "__main__":
    main()
