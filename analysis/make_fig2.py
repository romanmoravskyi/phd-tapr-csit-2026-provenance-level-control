"""Draw the signals of the stall experiment, variant 1 (Fig. 2 of the second article) from data/.

    python analysis/make_fig2.py [output file]

Needs matplotlib. The default output is analysis/out/fig2-signal-divergence.pdf.
"""
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from check_article_numbers import STALL, VARIANT_1, load, series

OUT = Path(__file__).resolve().parent / "out" / "fig2-signal-divergence.pdf"


def main():
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else OUT
    raw = load(STALL / (VARIANT_1 + ".series.json"))
    minutes = load(STALL / (VARIANT_1 + ".meta.json"))["phases_min"]
    cpu, bp, level = (series(raw[k]) for k in ("cpu_tm_pct", "bp_max_ms", "prov_level"))
    start = min(p[0][0] for p in (cpu, bp, level))

    def xy(points, scale=1.0):
        return [(t - start) / 60 for t, _ in points], [v * scale for _, v in points]

    plt.rcParams.update({"font.size": 7.5, "axes.linewidth": 0.6, "lines.linewidth": 0.8, "pdf.fonttype": 42})
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(3.46, 1.85), sharex=True, height_ratios=[2, 1])

    top.plot(*xy(cpu), color="tab:red")
    top.set_ylabel("CPU %", color="tab:red")
    top.set_ylim(0, 100)
    right = top.twinx()
    right.plot(*xy(bp, 1 / 1000), color="tab:blue")
    right.set_ylabel("backpressure ratio", color="tab:blue")
    right.set_ylim(0, 1.02)
    right.axhline(0.30, ls=":", color="tab:blue", alpha=0.55, lw=0.7)
    right.axhline(0.50, ls="--", color="tab:blue", alpha=0.55, lw=0.7)

    bottom.step(*xy(level), where="post", color="tab:green")
    bottom.set_yticks([0, 1, 2], ["NONE", "SUMMARY", "DETAILED"])
    bottom.set_ylim(-0.25, 2.25)
    bottom.set_xlabel("minutes from run start")

    # The grey band is the planned stall. The real switch of the throttle can be a few seconds off.
    for axis in (top, bottom):
        axis.axvspan(minutes["a"], minutes["a"] + minutes["b"], color="grey", alpha=0.13, lw=0)
    fig.tight_layout(pad=0.25, h_pad=0.4)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
