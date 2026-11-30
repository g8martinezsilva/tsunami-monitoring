"""Figure of the relevance-level sensitivity table (src/sensitivity.py) for the report and the paper.

python final/scripts/plot_sensitivity.py final/evidence/relevance_sensitivity_<stamp>.csv
-> final/report/figures/relevance_sensitivity.pdf and .png
"""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

BLUE, GREY, INK, MUTED = "#0072B2", "#8C8C8C", "#1f2a36", "#5c6670"
OUT = Path(__file__).resolve().parents[1] / "report" / "figures" / "relevance_sensitivity"

table = pd.read_csv(sys.argv[1])
labels = ["Baseline (M bands 6/7/8, 70 km, 300 km)" if p == "baseline" else f"{p}: {v}"
          for p, v in zip(table["parameter"], table["value"])]
rows = range(len(table))[::-1]  # baseline on top

fig, axes = plt.subplots(1, 2, figsize=(9, 3.4), sharey=True, gridspec_kw={"wspace": 0.08})
panels = [("recall_pct", "Tsunami-linked rated MODERATE or higher (%)\nhigher is better"),
          ("high_rate_not_linked_pct", "Not linked rated HIGH or higher (%)\nlower is better")]
for ax, (column, title) in zip(axes, panels):
    baseline = table.loc[0, column]
    ax.axvline(baseline, color=GREY, linewidth=1, linestyle=(0, (3, 3)), zorder=1)
    ax.hlines(list(rows), baseline, table[column], color=BLUE, linewidth=2, zorder=2)
    ax.scatter(table[column], list(rows), s=46, color=BLUE, edgecolor="white", linewidth=1.5, zorder=3)
    for y, value in zip(rows, table[column]):
        left = value < baseline  # label on the outer side, away from the stem
        ax.annotate(f"{value:.1f}", (value, y), xytext=(-7 if left else 7, 0), textcoords="offset points",
                    va="center", ha="right" if left else "left", fontsize=8, color=INK)
    ax.set_title(title, fontsize=9, color=INK, loc="left")
    ax.grid(axis="x", color="#e3e7eb", linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#c4ccd4")
    ax.tick_params(colors=MUTED, labelsize=8, length=0)
    ax.margins(x=0.15)
axes[0].set_yticks(list(rows), labels, fontsize=8, color=INK)
fig.text(0.01, -0.02, "USGS catalog 2010–2025, 1,929 earthquakes M ≥ 6, 163 linked to a NOAA tsunami. "
         "One parameter changed at a time; dashed line = baseline.", fontsize=7.5, color=MUTED)
for suffix in (".pdf", ".png"):
    fig.savefig(OUT.with_suffix(suffix), bbox_inches="tight", dpi=200)
print(OUT.with_suffix(".png"))
