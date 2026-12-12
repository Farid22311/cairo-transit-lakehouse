"""Render the README charts from the dbt marts (static PNGs for GitHub)."""
import os

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

LAKE = os.environ.get("LAKE_ROOT", "data")
OUT = os.path.join(os.path.dirname(__file__), "..", "docs", "img")
os.makedirs(OUT, exist_ok=True)
con = duckdb.connect(f"{LAKE}/warehouse/cairo_transit.duckdb", read_only=True)

BLUE, ORANGE, INK, INK2, GRID = "#257de0", "#f47230", "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlecolor": INK, "axes.titleweight": "bold", "axes.titlelocation": "left"})


def style(ax):
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


# 1. Punctuality by departure hour
df = con.sql("""select departure_hour, sum(trips) trips,
                sum(on_time_rate*trips)/sum(trips) on_time, bool_or(is_peak) peak
                from marts.mart_punctuality_by_hour group by 1 order by 1""").df()
fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
labels = [f"{h:02d}:00" for h in df.departure_hour]
ax.bar(labels, df.on_time * 100, color=[ORANGE if p else BLUE for p in df.peak], width=0.6)
for i, v in enumerate(df.on_time * 100):
    ax.text(i, v + 1.5, f"{v:.0f}%", ha="center", color=INK, fontsize=9)
ax.set_ylim(0, 105)
ax.set_ylabel("On-time arrivals (%)")
ax.set_title("On-time rate collapses in rush-hour departure slots")
ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color=BLUE), plt.Rectangle((0, 0), 1, 1, color=ORANGE)],
          labels=["off-peak", "contains peak slot"], frameon=False, loc="upper right", ncol=2)
style(ax)
fig.tight_layout()
fig.savefig(f"{OUT}/punctuality_by_hour.png")

# 2. Route scorecard: on-time vs load factor
df = con.sql("""select route_name, avg(on_time_rate) on_time, sum(seats_booked)/sum(seats_offered) lf
                from marts.mart_route_daily group by 1 order by on_time""").df()
fig, ax = plt.subplots(figsize=(8, 5), dpi=150)
ax.barh(df.route_name, df.on_time * 100, color=BLUE, height=0.6)
for i, (v, lf) in enumerate(zip(df.on_time * 100, df.lf, strict=True)):
    ax.text(v + 0.8, i, f"{v:.0f}%  · load {lf:.0%}", va="center", fontsize=8.5, color=INK2)
ax.set_xlim(0, 115)
ax.set_xlabel("On-time arrivals (%)")
ax.set_title("Route scorecard: punctuality and seat utilisation (Oct–Nov 2026)")
ax.grid(axis="x", color=GRID, linewidth=0.8)
ax.set_axisbelow(True)
fig.tight_layout()
fig.savefig(f"{OUT}/route_scorecard.png")

# 3. Weekly cohort retention
df = con.sql("""select cohort_week, cohort_users, week_number, retention_rate
                from marts.mart_user_weekly_retention where week_number <= 7 order by 1, 3""").df()
piv = df.pivot(index="cohort_week", columns="week_number", values="retention_rate")
sizes = df.groupby("cohort_week").cohort_users.first()
cmap = LinearSegmentedColormap.from_list("blue", ["#cce3fd", "#6aabf1", "#257de0", "#0e3d7e"])
fig, ax = plt.subplots(figsize=(8, 4.2), dpi=150)
ax.imshow(piv.values, cmap=cmap, vmin=0, vmax=1, aspect="auto")
for (r, c), v in __import__("numpy").ndenumerate(piv.values):
    if v == v:
        ax.text(c, r, f"{v:.0%}", ha="center", va="center", fontsize=8, color="#ffffff" if v > 0.55 else INK)
ax.set_xticks(range(piv.shape[1]), [f"W+{c}" for c in piv.columns])
ax.set_yticks(range(piv.shape[0]), [f"{d:%d %b} (n={sizes[d]:,})" for d in piv.index])
ax.set_title("Weekly rider retention by first-ride cohort")
for s in ax.spines.values():
    s.set_visible(False)
fig.tight_layout()
fig.savefig(f"{OUT}/cohort_retention.png")
print("charts written to", os.path.abspath(OUT))
