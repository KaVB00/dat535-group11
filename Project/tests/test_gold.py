"""Unit tests for Project/Gold/gold.py.

They use a small local Spark session and tiny made-up Silver tables, so no real
data and no network are needed.

Run from the repo root:
    python -m unittest Project.tests.test_gold -v
"""
import sys
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Gold"))
import gold


TRIP_SCHEMA = (
    "city string, start_station_id string, start_station_name string, "
    "end_station_id string, end_station_name string, duration double, "
    "distance_km double, speed_kmh double, local_hour int, is_weekend boolean, "
    "is_round_trip boolean, invalid_duration_flag boolean, "
    "invalid_coordinates_flag boolean, unrealistic_speed_flag boolean"
)


def trip(**kw):
    """One valid Silver trip row; override any column with keyword arguments."""
    row = dict(
        city="oslo", start_station_id="1", start_station_name="One",
        end_station_id="2", end_station_name="Two", duration=600.0,
        distance_km=1.0, speed_kmh=6.0, local_hour=8, is_weekend=False,
        is_round_trip=False, invalid_duration_flag=False,
        invalid_coordinates_flag=False, unrealistic_speed_flag=False,
    )
    row.update(kw)
    return row


def leg(a, b, **kw):
    """One trip from station a to station b (ids are the letters, names 'Station <letter>')."""
    return trip(start_station_id=a, start_station_name=f"Station {a}",
                end_station_id=b, end_station_name=f"Station {b}",
                is_round_trip=(a == b), **kw)


class TestGold(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder
                     .master("local[1]")
                     .appName("test-gold")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def trips(self, rows):
        return self.spark.createDataFrame(rows, TRIP_SCHEMA)

    def joined(self, rows):
        """Rows: (city, ts_local, temperature_2m, precipitation, trip_count)."""
        df = self.spark.createDataFrame(
            rows, "city string, ts_local string, temperature_2m double, "
                  "precipitation double, trip_count long")
        return df.withColumn("ts_local", F.col("ts_local").cast("timestamp"))

    def test_valid_trips_drops_invalid_duration_and_coordinates(self):
        rows = [trip(), trip(invalid_duration_flag=True), trip(invalid_coordinates_flag=True)]
        self.assertEqual(gold.valid_trips(self.trips(rows)).count(), 1)

    def test_day_part_bands(self):
        expected = {0: "night", 5: "night", 6: "early_morning", 7: "morning_rush",
                    9: "morning_rush", 10: "midday", 14: "midday", 15: "afternoon_rush",
                    17: "afternoon_rush", 18: "evening", 23: "evening"}
        df = gold.with_day_part(self.trips([trip(local_hour=h) for h in expected]))
        self.assertEqual({r["local_hour"]: r["day_part"] for r in df.collect()}, expected)

    def test_station_names_are_per_city(self):
        rows = [
            trip(city="oslo", start_station_id="1", start_station_name="Oslo One",
                 end_station_id="2", end_station_name="Oslo Two"),
            trip(city="bergen", start_station_id="1", start_station_name="Bergen One",
                 end_station_id="2", end_station_name="Bergen Two"),
        ]
        names = {(r["city"], r["station_id"]): r["station_name"]
                 for r in gold.station_names(self.trips(rows)).collect()}
        self.assertEqual(names, {("oslo", "1"): "Oslo One", ("oslo", "2"): "Oslo Two",
                                 ("bergen", "1"): "Bergen One", ("bergen", "2"): "Bergen Two"})

    def test_weather_demand_averages_per_bin_and_keeps_hours_6_to_23(self):
        rows = [
            ("oslo", "2026-01-01 05:00:00", 3.0, 0.0, 99),   # before 06: ignored
            ("oslo", "2026-01-01 06:00:00", 3.0, 0.0, 10),
            ("oslo", "2026-01-01 23:00:00", 3.0, 0.0, 20),
        ]
        out = gold.weather_demand(self.joined(rows)).collect()
        self.assertEqual(len(out), 1)
        row = out[0]
        self.assertEqual((row["temp_bin"], row["precip_bin"]), ("2: 0 to 5", "1: dry"))
        self.assertEqual(row["hours"], 2)
        self.assertEqual(row["avg_trips_per_hour"], 15.0)
        self.assertEqual(row["trips"], 30)

    def test_weather_demand_bin_edges(self):
        rows = [
            ("oslo", "2026-01-01 08:00:00", 5.0, 0.5, 1),    # 5 goes up, 0.5 goes up
            ("oslo", "2026-01-01 09:00:00", 0.0, 2.0, 1),
            ("oslo", "2026-01-01 10:00:00", 20.0, 0.0, 1),
            ("oslo", "2026-01-01 11:00:00", -0.1, 0.4, 1),
        ]
        bins = {(r["temp_bin"], r["precip_bin"])
                for r in gold.weather_demand(self.joined(rows)).collect()}
        self.assertEqual(bins, {("3: 5 to 10", "3: moderate"), ("2: 0 to 5", "4: heavy"),
                                ("6: 20 and above", "1: dry"), ("1: below 0", "2: light")})

    def test_hourly_profile_counts_shares_and_durations(self):
        rows = [
            trip(local_hour=8, duration=600.0), trip(local_hour=8, duration=800.0),
            trip(local_hour=8, duration=1000.0),
            trip(local_hour=8, duration=5000.0, invalid_duration_flag=True),  # ignored
            trip(local_hour=16, duration=400.0),
            trip(local_hour=12, is_weekend=True, duration=500.0),
            trip(local_hour=12, is_weekend=True, duration=700.0),
        ]
        out = {(r["is_weekend"], r["local_hour"]): r
               for r in gold.hourly_profile(self.trips(rows)).collect()}
        self.assertEqual(out[(False, 8)]["trips"], 3)
        self.assertEqual(out[(False, 8)]["avg_duration"], 800.0)
        self.assertEqual(out[(False, 8)]["share_pct"], 75.0)
        self.assertEqual(out[(False, 16)]["share_pct"], 25.0)
        self.assertEqual(out[(True, 12)]["trips"], 2)
        self.assertEqual(out[(True, 12)]["share_pct"], 100.0)

    def test_station_flows_values_and_zero_sum(self):
        rows = ([leg("A", "B")] * 3 + [leg("B", "A"), leg("A", "A"), leg("B", "C"),
                leg("A", "B", invalid_duration_flag=True)])   # last one is ignored
        out = {r["station_id"]: r for r in gold.station_flows(self.trips(rows)).collect()}
        a, b, c = out["A"], out["B"], out["C"]
        self.assertEqual((a["departures"], a["arrivals"], a["net_outflow"]), (4, 2, 2))
        self.assertEqual(a["imbalance_pct"], 33.3)
        self.assertEqual(a["station_name"], "Station A")
        self.assertEqual((b["departures"], b["arrivals"], b["net_outflow"]), (2, 3, -1))
        self.assertEqual(b["imbalance_pct"], -20.0)
        self.assertEqual((c["departures"], c["arrivals"], c["net_outflow"]), (0, 1, -1))
        self.assertEqual(c["imbalance_pct"], -100.0)
        self.assertEqual(sum(r["net_outflow"] for r in out.values()), 0)

    def test_od_routes_only_weekday_rush_between_different_stations(self):
        rows = ([leg("A", "B", local_hour=8)] * 3 + [leg("A", "C", local_hour=8)]
                + [leg("B", "A", local_hour=16)] * 2
                + [leg("C", "A", local_hour=8, is_weekend=True)] * 5   # weekend: ignored
                + [leg("A", "B", local_hour=12)] * 4                   # midday: ignored
                + [leg("A", "A", local_hour=8)] * 6)                   # round trips: ignored
        out = gold.od_routes(self.trips(rows), top_n=2).collect()
        got = {(r["day_part"], r["rank"]): (r["from_station"], r["to_station"], r["trips"])
               for r in out}
        self.assertEqual(got, {
            ("morning_rush", 1): ("Station A", "Station B", 3),
            ("morning_rush", 2): ("Station A", "Station C", 1),
            ("afternoon_rush", 1): ("Station B", "Station A", 2),
        })

    def test_trip_characteristics_null_distance_for_round_trips(self):
        rows = [
            leg("A", "B", duration=600.0, distance_km=1.0, speed_kmh=6.0),
            leg("A", "B", duration=700.0, distance_km=2.0, speed_kmh=8.0),
            leg("A", "B", duration=800.0, distance_km=3.0, speed_kmh=10.0),
            leg("A", "B", duration=60.0, distance_km=2.0, speed_kmh=120.0,
                unrealistic_speed_flag=True),                           # excluded
            leg("A", "A", duration=1000.0, distance_km=0.0, speed_kmh=0.0),
        ]
        out = {r["is_round_trip"]: r
               for r in gold.trip_characteristics(self.trips(rows)).collect()}
        one_way, round_trip = out[False], out[True]
        self.assertEqual(one_way["trips"], 3)
        self.assertEqual(one_way["avg_duration"], 700.0)
        self.assertEqual(one_way["median_duration"], 700.0)
        self.assertEqual(one_way["avg_distance_km"], 2.0)
        self.assertEqual(one_way["avg_speed_kmh"], 8.0)
        self.assertEqual(round_trip["trips"], 1)
        self.assertEqual(round_trip["avg_duration"], 1000.0)
        self.assertIsNone(round_trip["avg_distance_km"])
        self.assertIsNone(round_trip["avg_speed_kmh"])

    def test_build_gold_tables_returns_all_tables(self):
        trips = self.trips([leg("A", "B")])
        joined = self.joined([("oslo", "2026-01-01 08:00:00", 3.0, 0.0, 1)])
        tables = gold.build_gold_tables(trips, joined)
        self.assertEqual(set(tables), {"weather_demand", "hourly_profile", "station_flows",
                                       "od_routes", "trip_characteristics"})
        for name, df in tables.items():
            self.assertIn("_gold_processed_time", df.columns, name)


if __name__ == "__main__":
    unittest.main()