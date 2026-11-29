"""Export the Gold tables as CSV files plus a markdown summary.

Used by the workflows: the summary is shown on the run page and the CSV files
are uploaded as an artifact. The Gold tables are small, so this is cheap.

Run from the repo root:  python -m Project.Gold.export_gold
"""
import csv
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from Project.Gold.gold_pipeline import GoldPipeline

TABLES = ["weather_demand", "hourly_profile", "station_flows", "od_routes",
          "trip_characteristics"]
STATION_ROWS_PER_END = 10  # station_flows is long: show both ends of each city's list


def preview(name, cols, rows):
    """All rows for the small tables. For station_flows: the ten stations that lose most
    bikes and the ten that gain most, per city (rows arrive sorted by city, then net outflow)."""
    if name != "station_flows":
        return rows
    city = cols.index("city")
    n = STATION_ROWS_PER_END
    shown = []
    for c in sorted({r[city] for r in rows}):
        of_city = [r for r in rows if r[city] == c]
        shown += of_city if len(of_city) <= 2 * n else of_city[:n] + of_city[-n:]
    return shown


def sort_keys(name):
    return {
        "weather_demand": ["city", "temp_bin", "precip_bin"],
        "hourly_profile": ["city", "is_weekend", "local_hour"],
        "station_flows": ["city", F.desc("net_outflow")],
        "od_routes": ["city", "day_part", "rank"],
        "trip_characteristics": ["city", "is_round_trip"],
    }[name]


def fmt(value):
    if value is None:
        return ""
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


def to_markdown(name, cols, rows, total):
    lines = [f"## {name} ({len(rows)} of {total} rows shown)", ""]
    if name == "station_flows":
        lines += ["Ten stations with the largest net outflow and ten with the largest net inflow, per city.", ""]
    lines += ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for r in rows:
        lines.append("| " + " | ".join(fmt(v) for v in r) + " |")
    return "\n".join(lines) + "\n"


def export(spark, gold_dir, out_dir):
    """Write one CSV per table to out_dir and return the markdown summary."""
    out_dir.mkdir(parents=True, exist_ok=True)
    parts = ["# Gold tables\n"]
    for name in TABLES:
        df = spark.read.parquet(f"{gold_dir}/{name}")
        cols = [c for c in df.columns if not c.startswith("_")]
        rows = [tuple(r[c] for c in cols) for r in df.orderBy(*sort_keys(name)).collect()]
        with open(out_dir / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            writer.writerows(rows)
        parts.append(to_markdown(name, cols, preview(name, cols, rows), len(rows)))
    return "\n".join(parts)


def main():
    gold_dir = Path(GoldPipeline().gold_dir)
    out_dir = Path(os.environ.get("DAT535_EXPORT_DIR", gold_dir.parent / "gold_export"))
    spark = (SparkSession.builder.appName("gold-export")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        summary = export(spark, gold_dir, out_dir)
    finally:
        spark.stop()
    (out_dir / "summary.md").write_text(summary, encoding="utf-8")
    print(f"Exported {len(TABLES)} tables to {out_dir}")


if __name__ == "__main__":
    main()
