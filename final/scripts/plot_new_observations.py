"""Figure of the new observations per day during the incremental operation, for the final report.

The Gold governance publication stores, for every Silver capture day (UTC) and source, the number of
observations seen there for the first time (topic "volume", column new_observations). The figure keeps
only the days after the historical load, which is the day with the most new observations.

python final/scripts/plot_new_observations.py [datalake_gold/samples/governance_<stamp>.parquet]
-> final/report/figures/new_observations_by_day.pdf and .png
"""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
DEFAULT = ROOT / "datalake_gold" / "samples" / "governance_20261202_145634.parquet"
OUT = ROOT / "final" / "report" / "figures" / "new_observations_by_day"
INK, MUTED, GRID = "#1f2a36", "#5c6670", "#e3e7eb"
# Source colours of the dashboard (dashboard/theme.py SOURCE_COLORS)
SOURCES = [("usgs_realtime", "USGS Real-time", "#CC79A7"), ("usgs_fdsn", "USGS FDSN", "#0072B2"),
           ("ntwc", "NTWC", "#8C6D1F"), ("ptwc", "PTWC", "#5E3C99")]

governance = pd.read_parquet(sys.argv[1] if len(sys.argv) > 1 else DEFAULT)
volume = governance[governance["topic"] == "volume"]
daily = volume.pivot_table(index="period", columns="source", values="new_observations", aggfunc="sum").fillna(0)
daily = daily.sort_index()
historical_day = daily.sum(axis=1).idxmax()  # the day of the historical load has by far the most new rows
daily = daily[daily.index > historical_day]
daily = daily.reindex(columns=[s for s, _, _ in SOURCES], fill_value=0)
print(daily.astype(int).to_string())
print("total new observations:", int(daily.to_numpy().sum()))

fig, ax = plt.subplots(figsize=(7.5, 3.4))
x = range(len(daily))
bottom = [0] * len(daily)
for source, label, colour in SOURCES:
    values = daily[source].tolist()
    ax.bar(x, values, bottom=bottom, color=colour, width=0.62, label=label, zorder=2)
    bottom = [b + v for b, v in zip(bottom, values)]
for i, total in enumerate(bottom):
    ax.annotate(f"{int(total)}", (i, total), xytext=(0, 3), textcoords="offset points",
                ha="center", fontsize=8, color=INK)
ax.set_xticks(list(x), [pd.Timestamp(p).strftime("%d %b") for p in daily.index], fontsize=8, color=INK)
ax.set_ylabel("New observations", fontsize=9, color=INK)
ax.set_xlabel("Capture day (UTC)", fontsize=9, color=INK)
ax.grid(axis="y", color=GRID, linewidth=0.8, zorder=0)
for side in ("top", "right", "left"):
    ax.spines[side].set_visible(False)
ax.spines["bottom"].set_color("#c4ccd4")
ax.tick_params(colors=MUTED, labelsize=8, length=0)
ax.margins(y=0.12)
ax.legend(frameon=False, fontsize=8, ncol=4, loc="upper left", bbox_to_anchor=(0, 1.12))
for suffix in (".pdf", ".png"):
    fig.savefig(OUT.with_suffix(suffix), bbox_inches="tight", dpi=200)
print(OUT.with_suffix(".png"))
