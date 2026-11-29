"""Gold Pipeline: builds the Gold tables from the Silver tables and writes them as Parquet"""

import logging
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from Project.Gold import gold

log = logging.getLogger("gold")

class GoldPipeline:
    def __init__(self, silver_dir=None, gold_dir=None):
        default_raw = Path(__file__).resolve().parents[1] / "data" / "raw"
        raw_dir = Path(os.environ.get("DAT535_RAW_DIR", default_raw))
        self.silver_dir = str(silver_dir or os.environ.get("DAT535_SILVER_DIR", raw_dir.parent / "silver"))
        self.gold_dir = str(gold_dir or os.environ.get("DAT535_GOLD_DIR", Path(self.silver_dir).parent / "gold"))
        self.spark = None

    def create_spark_session(self):
        self.spark = (SparkSession.builder
                      .appName("gold")
                      .config("spark.sql.session.timeZone", "UTC")
                      .getOrCreate())
        self.spark.sparkContext.setLogLevel("WARN")

    def run(self) -> dict:
        try:
            self.create_spark_session()

            trips = self.spark.read.parquet(f"{self.silver_dir}/trips")
            joined = self.spark.read.parquet(f"{self.silver_dir}/trips_weather_hourly")

            rows = {}
            for name, df in gold.build_gold_tables(trips, joined).items():
                path = f"{self.gold_dir}/{name}"
                df.write.mode("overwrite").parquet(path)
                rows[name] = self.spark.read.parquet(path).count()

            #Check: every trip has one start and one end, so net outflow sums to zero per city
            flows = self.spark.read.parquet(f"{self.gold_dir}/station_flows")
            unbalanced = (flows.groupBy("city").agg(F.sum("net_outflow").alias("net"))
                          .filter("net != 0").count())

            if unbalanced:
                raise ValueError(f"net outflows does not sum to zero in {unbalanced} city/cities")

            metrics = {"layer": "gold", "rows": rows, "net_outflow_balanced": True}
            log.info("Gold metrics: %s", metrics)
            return {"status": "success", "metrics": metrics}

        except Exception:
            log.exception("Gold Pipeline failed")
            return {"status": "failed"}
        finally:
            if self.spark:
                self.spark.stop()
