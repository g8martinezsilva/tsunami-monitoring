"""Poster version of the relevance-level sensitivity figure: exactly 45 cm wide, type readable from 1.5 m.

python final/scripts/plot_sensitivity_poster.py final/evidence/relevance_sensitivity_<stamp>.csv
-> final/poster/figures/relevance_sensitivity.png (45 cm wide, 300 dpi)
"""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

BLUE, GREY, INK, MUTED = "#0072B2", "#8C8C8C", "#1f2a36", "#5c6670"
WIDTH_CM, HEIGHT_CM = 45, 24
OUT = Path(__file__).resolve().parents[1] / "poster" / "figures" / "relevance_sensitivity"
NAMES = {"baseline": "Baseline", "magnitude bands": "Magnitude bands", "shallow depth (km)": "Shallow depth",
         "history radius (km)": "History radius"}

table = pd.read_csv(sys.argv[1])
labels = ["Baseline" if p == "baseline" else f"{NAMES[p]} {v}{' km' if 'km' in p else ''}"
          for p, v in zip(table["parameter"], table["value"])]
labels = [label.replace("-0.5", "−0.5") for label in labels]
rows = list(range(len(table)))[::-1]  # baseline on top

plt.rcParams.update({"font.family": ["Lato", "DejaVu Sans"], "font.size": 26})
fig, axes = plt.subplots(1, 2, figsize=(WIDTH_CM / 2.54, HEIGHT_CM / 2.54), sharey=True)
fig.subplots_adjust(left=0.215, right=0.975, top=0.77, bottom=0.2, wspace=0.16)  # fixed size: exactly 45 cm wide
panels = [("recall_pct", "Tsunami-linked earthquakes\nrated MODERATE or higher (%)", "higher is better"),
          ("high_rate_not_linked_pct", "Other earthquakes\nrated HIGH or higher (%)", "lower is better")]
for ax, (column, title, hint) in zip(axes, panels):
    baseline = table.loc[0, column]
    ax.axvline(baseline, color=GREY, linewidth=2, linestyle=(0, (4, 4)), zorder=1)
    ax.hlines(rows, baseline, table[column], color=BLUE, linewidth=5, zorder=2)
    ax.scatter(table[column], rows, s=320, color=BLUE, edgecolor="white", linewidth=3, zorder=3)
    for y, value in zip(rows, table[column]):
        left = value < baseline  # label on the outer side, away from the stem
        ax.annotate(f"{value:.1f}", (value, y), xytext=(-16 if left else 16, 0), textcoords="offset points",
                    va="center", ha="right" if left else "left", fontsize=26, color=INK, fontweight="bold")
    ax.text(0, 1.13, title, transform=ax.transAxes, fontsize=27, color=INK, fontweight="bold", va="bottom")
    ax.text(0, 1.03, hint, transform=ax.transAxes, fontsize=24, color=MUTED, va="bottom")
    ax.grid(axis="x", color="#e3e7eb", linewidth=1.5)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#c4ccd4")
    ax.tick_params(colors=MUTED, labelsize=24, length=0, pad=8)
    low, high = table[column].min(), table[column].max()
    ax.set_xlim(low - 0.3 * (high - low), high + 0.2 * (high - low))  # room for the outer value labels
axes[0].set_yticks(rows, labels, fontsize=26, color=INK)
fig.text(0.01, 0.02, "USGS catalog 2010–2025: 1,929 earthquakes M ≥ 6, 163 linked to a NOAA tsunami. "
         "One parameter changed at a time.\nBaseline (dashed line): magnitude bands 6/7/8, shallow depth 70 km, "
         "history radius 300 km.", fontsize=21, color=MUTED, ha="left", va="bottom")
OUT.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(OUT.with_suffix(".png"), dpi=300)
print(OUT.with_suffix(".png"))
