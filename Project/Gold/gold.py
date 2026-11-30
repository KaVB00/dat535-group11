"""Gold layer: analysis-ready tables built from the Silver tables.

Each function takes Silver DataFrames and returns one small Gold table (one use case). 
Nothing here reads or writes files: GoldPipeline does that, so the functions can be tested with tiny DataFrames.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import avg, col, count, hour, when

def valid_trips(trips):
    """Keep trips with consistent duration and coordinates"""
    return trips.filter(~col("invalid_duration_flag") & ~col("invalid_coordinates_flag"))

def with_day_part(trips):
    """Add day_part from local_hour: night, early_morning, morning_rush, midday,
    afternoon_rush, evening"""
    h = col("local_hour")
    return trips.withColumn(
        "day_part",
        when(h.between(0, 5), "night")
        .when(h == 6, "early_morning")
        .when(h.between(7, 9), "morning_rush")
        .when(h.between(10, 14), "midday")
        .when(h.between(15, 17), "afternoon_rush")
        .otherwise("evening")
    )

def station_names(trips):
    """One name per (city, station_id). Station ids are only unique within a city"""
    starts = trips.select("city", col("start_station_id").alias("station_id"),
                          col("start_station_name").alias("station_name"))
    ends = trips.select("city", col("end_station_id").alias("station_id"),
                        col("end_station_name").alias("station_name"))
    return (starts.union(ends).groupBy("city", "station_id")
            .agg(F.first("station_name", ignorenulls=True).alias("station_name")))

def weather_demand(joined):
    """Average trips per hour by temperature and precipitation bin (local hours 06-23)"""
    t, p = col("temperature_2m"), col("precipitation")
    temp_bin = (when(t < 0, "1: below 0")
                .when(t < 5, "2: 0 to 5")
                .when(t < 10, "3: 5 to 10")
                .when(t < 15, "4: 10 to 15")
                .when(t < 20, "5: 15 to 20")
                .otherwise("6: 20 and above"))
    precip_bin = (when(p == 0, "1: dry")
                  .when(p < 0.5, "2: light")
                  .when(p < 2, "3: moderate")
                  .otherwise("4: heavy"))
    return (joined
            .filter(hour("ts_local").between(6, 23))
            .withColumn("temp_bin", temp_bin)
            .withColumn("precip_bin", precip_bin)
            .groupBy("city", "temp_bin", "precip_bin")
            .agg(count("*").alias("hours"),
                 avg("trip_count").alias("avg_trips_per_hour"),
                 F.sum("trip_count").alias("trips")))

def hourly_profile(trips):
    """Trips per local hour, weekday vs weekend, with each hour's share of the day."""
    w = Window.partitionBy("city", "is_weekend")
    return(valid_trips(trips)
           .groupBy("city", "is_weekend", "local_hour")
           .agg(count("*").alias("trips"), avg("duration").alias("avg_duration"))
           .withColumn("share_pct", F.round(col("trips")/ F.sum("trips").over(w) * 100, 2)))

def station_flows(trips):
    """Departures, arrivals, net outflow and relative imbalance per station"""
    v = valid_trips(trips)
    dep = (v.groupBy("city", col("start_station_id").alias("station_id"))
           .agg(count("*").alias("departures")))
    arr = (v.groupBy("city", col("end_station_id").alias("station_id"))
           .agg(count("*").alias("arrivals")))
    return (dep.join(arr, ["city", "station_id"], "full_outer")
            .fillna(0, ["departures", "arrivals"])
            .withColumn("net_outflow", col("departures") - col("arrivals"))
            .withColumn("imbalance_pct",
                        F.round(col("net_outflow") / (col("departures") + col("arrivals")) * 100, 1))
            .join(station_names(trips), ["city", "station_id"], "left"))

def od_routes(trips, top_n=10):
    """Top routes between two different stations on weekdays in the morning and afternoon
    rush, per city and day part."""
    routes = (with_day_part(valid_trips(trips))
              .filter(~col("is_round_trip") & ~col("is_weekend")
                      & col("day_part").isin("morning_rush", "afternoon_rush"))
               .groupBy("city", "day_part", "start_station_id", "end_station_id")
               .agg(count("*").alias("trips")))
    w = (Window.partitionBy("city", "day_part")
         .orderBy(F.desc("trips"), "start_station_id", "end_station_id"))
    ranked = routes.withColumn("rank", F.row_number().over(w)).filter(col("rank") <= top_n)

    names = station_names(trips)
    from_names = names.select("city", col("station_id").alias("start_station_id"),
                              col("station_name").alias("from_station"))
    to_names = names.select("city", col("station_id").alias("end_station_id"),
                            col("station_name").alias("to_station"))
    return (ranked.join(from_names, ["city", "start_station_id"], "left")
            .join(to_names, ["city", "end_station_id"], "left")
            .select("city", "day_part", "rank", "start_station_id", "from_station",
                    "end_station_id", "to_station", "trips"))

def trip_characteristics(trips):
    """Duration, distance, and speed for round trips vs one-way trips"""
    v = valid_trips(trips).filter(~F.coalesce(col("unrealistic_speed_flag"), F.lit(False)))
    return (v.groupBy("city", "is_round_trip")
            .agg(count("*").alias("trips"),
                 avg("duration").alias("avg_duration"),
                 F.percentile_approx("duration", 0.5).alias("median_duration"),
                 avg(when(~col("is_round_trip"), col("distance_km"))).alias("avg_distance_km"),
                 avg(when(~col("is_round_trip"), col("speed_kmh"))).alias("avg_speed_kmh")))

def build_gold_tables(silver_trips, silver_trips_weather):
    """Return all Gold tables as {name: DataFrame}, each with a processing timestamp"""
    tables = {
        "weather_demand": weather_demand(silver_trips_weather),
        "hourly_profile": hourly_profile(silver_trips),
        "station_flows": station_flows(silver_trips),
        "od_routes": od_routes(silver_trips),
        "trip_characteristics": trip_characteristics(silver_trips),
    }
    return {name: df.withColumn("_gold_processed_time", F.current_timestamp())
            for name, df in tables.items()}