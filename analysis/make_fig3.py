"""Draw the mean provenance level per phase of the threshold sweep (Fig. 3 of the second article).

    python analysis/make_fig3.py [output file]

Every bar is read from the CSV files of the sweep. Needs matplotlib.
The default output is analysis/out/fig3-threshold-sweep.pdf.
"""
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from check_article_numbers import SWEEP, phases, rows

OUT = Path(__file__).resolve().parent / "out" / "fig3-threshold-sweep.pdf"


def main():
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else OUT
    cells = rows(SWEEP / "threshold-sweep-summary-20260716T213012Z.csv")
    tables = [phases(SWEEP / c["csv"]) for c in cells]

    plt.rcParams.update({"font.size": 7.5, "axes.linewidth": 0.6, "pdf.fonttype": 42})
    fig, axis = plt.subplots(figsize=(3.46, 1.3))
    width = 0.27
    for shift, phase, color, label in ((-width, "A", "tab:cyan", "A baseline"),
                                       (0.0, "B", "tab:blue", "B stall"),
                                       (width, "C", "tab:orange", "C recovery")):
        axis.bar([i + shift for i in range(len(cells))], [float(t[phase]["prov_level"]) for t in tables],
                 width=width * 0.92, color=color, label=label, zorder=2)
    axis.set_xticks(range(len(cells)), [c["cell"] for c in cells])
    axis.set_yticks([0, 1, 2])
    axis.set_ylabel("mean level")
    axis.grid(axis="y", lw=0.4, color="0.85", zorder=0)
    fig.legend(loc="upper center", ncol=3, frameon=False)
    fig.tight_layout(pad=0.25, rect=(0, 0, 1, 0.86))
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
