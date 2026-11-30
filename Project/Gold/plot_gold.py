"""Make report figures from the exported Gold CSV files.

Reads the CSV files written by Project.Gold.export_gold and writes every figure
twice to <export dir>/figures/: as PDF (vector, for LaTeX) and as PNG (for quick
viewing and the CI artifact). Only matplotlib and the standard library are needed.

Run from the repo root:
    python -m Project.Gold.plot_gold                 # uses the same folders as the pipeline
    python -m Project.Gold.plot_gold path/to/export  # or a folder with the CSV files

Figure sizes match the ACM two-column template (column 3.4 in, page 7.1 in), so the
text stays readable when the figure is included at its natural size.
"""
import csv
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter

# ---- colours (validated palette: categorical slots 1-2, blue ordinal ramp, blue/red pair)
BLUE, ORANGE, RED = "#257de0", "#f47230", "#ec4647"
RAIN = {  # ordered categories -> one hue, light to dark
    "1: dry": "#84b9f3",
    "2: light": "#338ced",
    "3: moderate": "#1b64be",
    "4: heavy": "#0e3d7e",
}
RAIN_LABEL = {"1: dry": "Dry", "2: light": "Light", "3: moderate": "Moderate", "4: heavy": "Heavy"}
RAIN_MARKER = {"1: dry": "o", "2: light": "s", "3: moderate": "^", "4: heavy": "D"}
TEMP_LABEL = {"1: below 0": "<0", "2: 0 to 5": "0–5", "3: 5 to 10": "5–10",
              "4: 10 to 15": "10–15", "5: 15 to 20": "15–20", "6: 20 and above": "≥20"}
GRAY = "#b3b3b3"
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

CITIES = ["oslo", "bergen", "trondheim"]  # by size, so the order is the same in every figure
MIN_HOURS = 30  # weather bins with fewer hours are too noisy to draw

plt.rcParams.update({
    "font.size": 8, "axes.titlesize": 8.5, "axes.labelsize": 8,
    "xtick.labelsize": 7.5, "ytick.labelsize": 7.5, "legend.fontsize": 7.5,
    "text.color": INK, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.edgecolor": AXIS, "axes.linewidth": 0.8, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "axes.axisbelow": True,
    "grid.color": GRID, "grid.linewidth": 0.6, "grid.linestyle": "-",
    "xtick.major.size": 0, "ytick.major.size": 0, "legend.frameon": False,
    "pdf.fonttype": 42, "savefig.dpi": 200,
})


# ------------------------------------------------------------------ helpers
def load(export_dir, name):
    with open(Path(export_dir) / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(value):
    return float(value) if value not in ("", None) else None


def city_title(city):
    return city.capitalize()


def thousands(x, _pos=None):
    text = f"{abs(x):,.0f}".replace(",", "\u2009")
    return ("−" + text) if x < 0 else text


def save(fig, out_dir, name):
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{name}.pdf", bbox_inches="tight")
    fig.savefig(out_dir / f"{name}.png", bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {name}.pdf / .png")


def clip(text, n):
    return text if len(text) <= n else text[: n - 1] + "…"


# ------------------------------------------------------------------ figures
def fig_weather_temperature(rows, out_dir):
    """Trips per hour against temperature, one line per precipitation class, one panel per city."""
    temp_bins = sorted({r["temp_bin"] for r in rows})
    fig, axes = plt.subplots(1, 3, figsize=(7.1, 2.55), sharex=True)
    for ax, city in zip(axes, CITIES):
        for precip, color in RAIN.items():
            pts = [(i, num(r["avg_trips_per_hour"]))
                   for i, b in enumerate(temp_bins)
                   for r in rows
                   if r["city"] == city and r["temp_bin"] == b and r["precip_bin"] == precip
                   and num(r["hours"]) >= MIN_HOURS]
            if pts:
                ax.plot(*zip(*pts), color=color, marker=RAIN_MARKER[precip], lw=1.6, ms=3.6,
                        markeredgecolor="white", markeredgewidth=0.5)
        ax.set_title(city_title(city), loc="left", color=INK)
        ax.set_xticks(range(len(temp_bins)))
        ax.set_xticklabels([TEMP_LABEL[b] for b in temp_bins])
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(FuncFormatter(thousands))
    axes[0].set_ylabel("Average trips per hour")
    axes[1].set_xlabel("Temperature (°C)")
    handles = [Line2D([], [], color=c, marker=RAIN_MARKER[p], lw=1.6, ms=3.6,
                      markeredgecolor="white", markeredgewidth=0.5, label=RAIN_LABEL[p])
               for p, c in RAIN.items()]
    fig.legend(handles=handles, loc="lower center", ncol=4, title="Precipitation",
               title_fontsize=7.5, bbox_to_anchor=(0.5, -0.17), handlelength=1.8)
    fig.tight_layout(w_pad=1.2)
    save(fig, out_dir, "weather_temperature")


def fig_rain_effect(rows, out_dir, temp_bin="4: 10 to 15"):
    """Demand in rain as a share of demand in dry weather at the same temperature."""
    classes = ["2: light", "3: moderate", "4: heavy"]
    width = 0.24
    fig, ax = plt.subplots(figsize=(3.4, 2.45))
    for k, precip in enumerate(classes):
        for i, city in enumerate(CITIES):
            cell = {r["precip_bin"]: r for r in rows if r["city"] == city and r["temp_bin"] == temp_bin}
            dry = num(cell["1: dry"]["avg_trips_per_hour"])
            r = cell.get(precip)
            if not r or num(r["hours"]) < MIN_HOURS:
                continue
            value = num(r["avg_trips_per_hour"]) / dry * 100
            x = i + (k - 1) * (width + 0.03)
            ax.bar(x, value, width, color=RAIN[precip], edgecolor="white", linewidth=1.0)
            ax.text(x, value + 1.5, f"{value:.0f}", ha="center", va="bottom", fontsize=7, color=INK)
    ax.axhline(100, color=AXIS, lw=0.8)
    ax.text(2.45, 101.5, "dry = 100", ha="right", va="bottom", fontsize=7, color=INK2)
    ax.set_xticks(range(len(CITIES)))
    ax.set_xticklabels([city_title(c) for c in CITIES])
    ax.set_ylim(0, 112)
    ax.set_ylabel(f"% of dry-weather trips, {TEMP_LABEL[temp_bin]} °C")
    ax.grid(axis="x", visible=False)
    ax.legend(handles=[Patch(color=RAIN[p], label=RAIN_LABEL[p]) for p in classes],
              loc="upper center", ncol=3, bbox_to_anchor=(0.5, -0.13), title="Precipitation",
              title_fontsize=7.5, handlelength=1.0, columnspacing=1.2)
    fig.tight_layout()
    save(fig, out_dir, "rain_effect")


def fig_hourly_profile(rows, out_dir):
    """Share of the day's trips per local hour, weekdays against weekends."""
    fig, axes = plt.subplots(1, 3, figsize=(7.1, 2.4), sharex=True, sharey=True)
    for ax, city in zip(axes, CITIES):
        for weekend, color, marker in ((False, BLUE, "o"), (True, ORANGE, "s")):
            share = {int(r["local_hour"]): num(r["share_pct"]) for r in rows
                     if r["city"] == city and (r["is_weekend"] == "True") == weekend}
            hours = list(range(24))
            ax.plot(hours, [share.get(h, 0.0) for h in hours], color=color, marker=marker,
                    lw=1.6, ms=2.8, markeredgecolor="white", markeredgewidth=0.4)
        ax.set_title(city_title(city), loc="left", color=INK)
        ax.set_xticks([0, 6, 12, 18, 23])
    top = max(line.get_ydata().max() for ax in axes for line in ax.get_lines())
    axes[0].set_ylim(0, top * 1.08)  # shared y-axis: set once, after every line exists
    axes[0].set_ylabel("Share of the day's trips (%)")
    axes[1].set_xlabel("Local hour of day (trip start)")
    handles = [Line2D([], [], color=BLUE, marker="o", lw=1.6, ms=3, label="Weekdays"),
               Line2D([], [], color=ORANGE, marker="s", lw=1.6, ms=3, label="Weekends")]
    fig.legend(handles=handles, loc="lower center", ncol=2, bbox_to_anchor=(0.5, -0.12))
    fig.tight_layout(w_pad=1.2)
    save(fig, out_dir, "hourly_profile")


def fig_station_flows(rows, out_dir, city="oslo", n=10):
    """The stations that lose most bikes and those that gain most, as net outflow."""
    stations = sorted((r for r in rows if r["city"] == city), key=lambda r: -num(r["net_outflow"]))
    picked = stations[:n] + stations[-n:]
    names = [clip(r["station_name"], 30) for r in picked]
    values = [num(r["net_outflow"]) for r in picked]
    colors = [BLUE if v > 0 else RED for v in values]
    fig, ax = plt.subplots(figsize=(3.4, 3.7))
    ypos = list(range(len(picked)))[::-1]
    ax.barh(ypos, values, height=0.68, color=colors, edgecolor="white", linewidth=0.8)
    ax.set_yticks(ypos)
    ax.set_yticklabels(names, fontsize=6.6, color=INK)
    ax.axvline(0, color=AXIS, lw=0.8)
    ax.xaxis.set_major_formatter(
        FuncFormatter(lambda x, _p: ("−" if x < 0 else "") + f"{abs(x) / 1000:.0f}"))
    ax.set_xlabel("Net outflow (thousand trips)")
    ax.grid(axis="y", visible=False)
    ax.legend(handles=[Patch(color=BLUE, label="More departures than arrivals"),
                       Patch(color=RED, label="More arrivals than departures")],
              loc="upper center", bbox_to_anchor=(0.3, -0.13), ncol=1, handlelength=1.0)
    ax.set_title(f"{city_title(city)}: most one-sided stations", loc="left", fontsize=8.5, color=INK)
    fig.tight_layout()
    save(fig, out_dir, f"station_flows_{city}")


def fig_od_routes(rows, out_dir, city="oslo"):
    """Busiest weekday rush-hour routes. Routes that reappear reversed in the other rush are highlighted."""
    by_part = {}
    for r in rows:
        if r["city"] == city:
            by_part.setdefault(r["day_part"], []).append(r)
    for part in by_part:
        by_part[part].sort(key=lambda r: int(r["rank"]))
    pairs = {p: {(r["from_station"], r["to_station"]) for r in by_part.get(p, [])}
             for p in ("morning_rush", "afternoon_rush")}
    titles = {"morning_rush": f"{city_title(city)}, morning rush (07–10)",
              "afternoon_rush": f"{city_title(city)}, afternoon rush (15–18)"}
    other = {"morning_rush": "afternoon_rush", "afternoon_rush": "morning_rush"}
    fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.9), sharex=True)
    for ax, part in zip(axes, ("morning_rush", "afternoon_rush")):
        routes = by_part.get(part, [])
        colors = [BLUE if (r["to_station"], r["from_station"]) in pairs[other[part]] else GRAY
                  for r in routes]
        ypos = list(range(len(routes)))[::-1]
        ax.barh(ypos, [num(r["trips"]) for r in routes], height=0.68, color=colors,
                edgecolor="white", linewidth=0.8)
        ax.set_yticks(ypos)
        ax.set_yticklabels([clip(f'{r["from_station"]} → {r["to_station"]}', 48) for r in routes],
                           fontsize=6.4, color=INK)
        ax.set_title(titles[part], loc="left", color=INK)
        ax.xaxis.set_major_formatter(FuncFormatter(thousands))
        ax.grid(axis="y", visible=False)
    axes[0].set_xlabel("Weekday trips")
    axes[1].set_xlabel("Weekday trips")
    fig.legend(handles=[Patch(color=BLUE, label="Also a top-10 route in the opposite direction in the other rush"),
                        Patch(color=GRAY, label="Other routes")],
               loc="lower center", ncol=2, bbox_to_anchor=(0.5, -0.09), handlelength=1.0)
    fig.tight_layout(w_pad=1.0)
    save(fig, out_dir, f"od_routes_{city}")


def fig_trip_types(rows, out_dir):
    """Median duration of one-way and round trips, with the share of round trips per city."""
    fig, ax = plt.subplots(figsize=(3.4, 2.5))
    width = 0.34
    labels = []
    for i, city in enumerate(CITIES):
        cell = {r["is_round_trip"] == "True": r for r in rows if r["city"] == city}
        total = num(cell[True]["trips"]) + num(cell[False]["trips"])
        labels.append(f"{city_title(city)}\n{num(cell[True]['trips']) / total * 100:.1f}% round trips")
        for k, (is_round, color) in enumerate(((False, BLUE), (True, ORANGE))):
            minutes = num(cell[is_round]["median_duration"]) / 60
            x = i + (k - 0.5) * (width + 0.03)
            ax.bar(x, minutes, width, color=color, edgecolor="white", linewidth=1.0)
            ax.text(x, minutes + 0.25, f"{minutes:.1f}", ha="center", va="bottom", fontsize=7, color=INK)
    ax.set_xticks(range(len(CITIES)))
    ax.set_xticklabels(labels)
    ax.set_ylabel("Median trip duration (min)")
    ax.set_ylim(0, 17.5)
    ax.grid(axis="x", visible=False)
    ax.legend(handles=[Patch(color=BLUE, label="One-way"), Patch(color=ORANGE, label="Round trip")],
              loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, handlelength=1.0)
    fig.tight_layout()
    save(fig, out_dir, "trip_types")


from functools import partial

FIGURES = [
    ("weather_demand", fig_weather_temperature),
    ("weather_demand", fig_rain_effect),
    ("hourly_profile", fig_hourly_profile),
    *[("station_flows", partial(fig_station_flows, city=c)) for c in CITIES],
    *[("od_routes", partial(fig_od_routes, city=c)) for c in CITIES],
    ("trip_characteristics", fig_trip_types),
]


def default_export_dir():
    from Project.Gold.gold_pipeline import GoldPipeline  # same folder rule as the pipeline
    import os
    gold_dir = Path(GoldPipeline().gold_dir)
    return Path(os.environ.get("DAT535_EXPORT_DIR", gold_dir.parent / "gold_export"))


def main():
    export_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else default_export_dir()
    out_dir = export_dir / "figures"
    cache = {}
    for table, make in FIGURES:
        if table not in cache:
            cache[table] = load(export_dir, table)
        make(cache[table], out_dir)
    print(f"Figures written to {out_dir}")


if __name__ == "__main__":
    main()
