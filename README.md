# DAT535 Project: Bike-sharing and Weather Analysis

A reproducible PySpark pipeline that follows the medallion architecture (Bronze, Silver, Gold). It combines trip data from the city bike systems in **Oslo, Bergen, and Trondheim** with **hourly weather data** and produces five small analysis tables, CSV exports and figures.

## What the pipeline does

| Layer | What happens | Output |
| --- | --- | ---|
| **Bronze** | Downloads the raw files and keeps them unchanged, together with a JSONL manifest (source, hash, status, run id). | `raw/trips/<city>/*.csv`, `raw/weather/`, `raw/_manifest/` |
| **Silver** | Removes duplicates, types the columns, converts timestamps to UTC and local time, flags invalid records, and joins every trip with the weather of the hour it started. | Parquet tables `weather`, `trips`, `trips_weather_hourly` |
| **Gold** | Aggregates the Silver tables into five use-case tables. | Parquet tables, see below |

Data Sources:

- Trips: monthly CSV files from Urban Sharing's open data service (https://data.urbansharing.com), operated for Oslo Bysykkel, Bergen Bysykkel, and Trondheim Bysykkel. License: NLOD 2.0.
-  Weather: Open-Meteo Historical Weather API (hourly values, one coordinate per city, from January 2022). License: CC BY 4.0.

### Gold tables

| Table | Use case | Rows (currently data through Oct 2026) |
| --- | --- | --- |
| `weather_demand` | How temperature and precipitation affect demand | 72 |
| `hourly_profile` | How demand varies over the day, weekdays and weekends | 136 |
| `station_flows` | Which stations lose or gain bikes (net outflow per station) | 506 |
| `od_routes` | The busiest routes in the morning and afternoon rush | 60 |
| `trip_characteristics` | How one-way and round trips differ | 6 |

The raw data grows every month, so a new run gives slightly different row counts and figures than those above and in the report.

## Repository Layout

```
run_pipeline.py            Single entry point for all layers
Project/
  Bronze/ingest.py         Bronze: download and manifest
  Silver/                  Silver: silver_pipeline.py, silver_trips.py,
                           silver_weather.py, silver_trips_weather.py
  Gold/                    Gold: gold.py, gold_pipeline.py,
                           export_gold.py (CSV + summary), plot_gold.py (figures)
  tests/                   Unit tests (unittest, local Spark)
  notebooks/               Exploration notebooks for Silver and Gold
  data/                    Created at run time: raw/, silver/, gold/ (ignored by git)
.github/workflows/         project-ci.yml, dat535-dev.yml, dat535-prod.yml
```

## Setup

Requirements: Python 3, Java 8, 11, or 17 (needed by Spark), and the packages in `Project/requirements.txt` (PySpark and matplotlib).

```bash
python3 -m venv ~/spark-env
source ~/spark-env/bin/activate
pip install -r Project/requirements.txt
java -version
```

On macOS, install Java first (for example `brew install openjdk@17`) and set `export SPARK_LOCAL_IP=127.0.0.1` before running Spark, to avoid a bind error.

## Running the pipeline

Run everything from the repository root:

```bash
python run_pipeline.py project #Bronze, Silver, and Gold, in that order
python run_pipeline.py bronze #only download and register the raw files
python run_pipeline.py silver #only build the Silver tables (need Bronze data)
python run_pipeline.py gold #only build the Gold tables (needs Silver tables)
```

Each layer returns its metrics as a dictionary (rows in and out, duplicates removed, flagged trips, trips without weather, and so on). The Bronze step needs network access the first time, since it downloads the data.

The first full run takes a while, because it downloads about 1.7 GB of raw data and then builds all three layers.

### Where the data is stored

By default all layers are stored under `Project/data/`:

```
Project/data/raw      Bronze
Project/data/silver   Silver
Project/data/gold     Gold
```

The folders can be changed with environment variables:

| Variable | Meaning |
| --- | --- |
| `DAT535_RAW_DIR` | Bronze folder. Silver defaults to a `silver` folder next to it, and Gold to a `gold` folder next to that. |
| `DAT535_SILVER_DIR` | Silver folder (overrides the default above) |
| `DAT535_GOLD_DIR` | Gold folder (overrides the default above) |
| `DAT535_EXPORT_DIR` | Folder for CSV export and figures (default: `gold_export` next to the Gold folder) |

The GitHub workflows use this to keep development and production data apart 
(`$HOME/spark-lab-data/dev` and `$HOME/spark-lab-data/prod` on the runner).

## Tests

```bash
python -m unittest discover -s Project/tests
```

The tests use small DataFrames in a local Spark session and cover the Silver cleaning rules, the trips and weather join and the Gold tables. They take about a minute. On macOS, set `SPARK_LOCAL_IP` first (see Setup)

## Results: tables and figures

After a full run, export the Gold tables and draw the figures:

```bash
python -m Project.Gold.export_gold    # CSV files and summary.md in Project/data/gold_export/
python -m Project.Gold.plot_gold      # PDF and PNG figures in Project/data/gold_export/figures/
```

The figures are: temperature and precipitation against demand, the effect of rain, the hourly profile, station flows, and rush-hour routes for each city, and trip types.

## GitHub Actions

| Workflow | When it runs | What it does |
| --- | --- | --- |
| `project-ci.yml` | Pull requests that change Bronze, Silver, Gold, the tests or `run_pipeline.py` | Runs the unit tests |
| `dat535-dev.yml` | Push to `dev`, every Monday 06:00 UTC, or manually | Runs the tests, then the full pipeline on the self-hosted runner (environment `dev`), exports the Gold tables and figures, and uploads them as the artifact `dev-gold-<run number>` |
| `dat535-prod.yml` | Manually, or every Monday 09:00 UTC | Runs the selected pipeline (`project`, `bronze`, `silver`, or `gold`) on the self-hosted runner (environment `main`) |

The summary of the Gold tables is also shown on the summary page of each development run.

## Troubleshooting

- **`PATH_NOT_FOUND` when running Silver or Gold:** the previous layer has not been run, or the folders differ.
Run `python run_pipeline.py project` or check the `DAT535_*_DIR` variables.
- **`BindException: Cannot assign requested address sparkDriver`**: run `export SPARK_LOCAL_IP=127.0.0.1` before starting.
- **`ModuleNotFoundError: Project`:** run the commands from the repository root, and use `python -m Project.Gold...` for the modules.
- **A few of the newest trips have no weather:** the weather archive lags a few days behind the trip data. The Silver metrics report them as `trips_unmatched`.












----------------------------------------------------------------------------------------

# DAT535

## Spark Lab Pipelines

Spark pipelines for learning distributed data processing.

### Repo Structure

```text
.
├── README.md                    # This file
├── project_cicd_guide.md        # Dev/Prod CI/CD hands-on guide (GitHub Environments, branch strategy, exercise)
├── run_pipeline.py              # Pipeline orchestrator (lab2 -> lab3)
├── lab2_pipeline.py             # Lab 2: Fundamentals + MapReduce + Medallion Architecture
├── lab3_pipeline.py             # Lab 3: Window functions, joins, UDFs, streaming, production patterns
├── lab1_install-spark.sh        # Lab 1: Bash script to install Spark, Java, Python 3.11 & packages
├── lab2_spark_fundamentals.ipynb# Lab 2 notebook: Fundamentals + MapReduce + Medallion Architecture
├── lab3_advanced_spark.ipynb    # Lab 3 notebook: Window functions, joins, UDFs, streaming, production patterns
└── .github/
    └── workflows/
        ├── pipeline.yml         # Scheduled & dispatch pipeline workflow
        ├── dat535-dev.yml       # Dev branch CI pipeline workflow
        └── dat535-prod.yml      # Main branch production deployment workflow
```

### Overview

The Jupyter notebooks in this folder teach Apache Spark end-to-end across **two consolidated labs**
that share **one single e-commerce clickstream dataset** (generated once in Lab 2, reused by Lab 3):

| Lab   | Notebook                        | Key Concepts                                                                                                                                                                                                                                                 |
| ----- | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Lab 2 | `lab2_spark_fundamentals.ipynb` | SparkSession & architecture, RDD/DataFrame/SQL/pandas conversions, column ops & type casting, filtering/sorting/aggregations, Parquet/CSV/JSON I/O, MapReduce with RDDs, the Medallion Architecture (Bronze/Silver/Gold)                                     |
| Lab 3 | `lab3_advanced_spark.ipynb`     | Window functions, partitioning strategies, caching/persistence, every join type + broadcast joins, query optimization, UDFs vs pandas UDFs vs built-ins, Structured Streaming basics, production patterns (incremental processing, data quality, SCD Type 2) |

The `.py` pipeline scripts (`lab2_pipeline.py`, `lab3_pipeline.py`, `run_pipeline.py`) mirror the same
two-lab structure as the notebooks: `lab2_pipeline.py` generates the shared dataset and builds the
Medallion pipeline, and `lab3_pipeline.py` loads Lab 2's Silver output and runs the advanced/production
patterns. Run Lab 2 before Lab 3 (or use `python run_pipeline.py all`).

### Quick Start

1. **Install Prerequisites (Lab 1)**:

    Complete the `lab1_install-spark.sh` script on Ubuntu VM for clearting Spark.

   ```bash
   chmod +x lab1_install-spark.sh
   ./lab1_install-spark.sh
   source ~/spark-env/bin/activate
   ```

2. Run Pipeline Scripts:

    ```bash
    # Run individual labs
    python run_pipeline.py lab2
    python run_pipeline.py lab3

    # Run all labs (Lab 2 then Lab 3)
    python run_pipeline.py all
    ```

### Lab Details

#### Lab 2: Spark Fundamentals & the Medallion Architecture

**Learning Objectives:**

- Create and configure a SparkSession; understand driver/executor/task/partition
- Convert data between RDD, DataFrame, SQL views and pandas
- Perform DataFrame operations (select, withColumn, cast, filter, sort)
- Run aggregations and groupBy operations
- Read/write data in multiple formats (Parquet, CSV, JSON, partitioned)
- Apply MapReduce patterns directly with RDDs (map, flatMap, reduceByKey)
- Build a Bronze -> Silver -> Gold pipeline with data-quality quarantining

**Output (shared with Lab 3):**

```text
~/spark-lab-data/shared/
├── bronze/events/
├── silver/
│   ├── events/
│   └── quarantine/
└── gold/
    ├── daily_metrics/
    ├── user_metrics/
    ├── product_metrics/
    └── category_metrics/

~/spark-lab-data/lab2/            # scratch I/O examples (parquet/csv/json/partitioned)
```

#### Lab 3: Advanced Spark & Production Patterns

**Learning Objectives:**

- Master window functions (ranking, lag/lead, running totals, moving averages)
- Understand partitioning strategies and partition pruning
- Implement caching/persistence and compare storage levels
- Perform every join type (inner/left/right/full/semi/anti) and optimize with broadcast joins
- Apply query optimization techniques (filter/column pushdown, execution plans)
- Compare UDFs, pandas UDFs and built-in functions
- Build a minimal Structured Streaming pipeline with a windowed aggregation
- Learn production patterns: incremental processing, data quality checks, SCD Type 2, safe aggregation

**Input:** loads the Silver-layer dataset produced by Lab 2 from `~/spark-lab-data/shared/silver/events`
(run Lab 2 first).

**Output:**

```text
~/spark-lab-data/lab3/
└── partitioned_data/
    ├── no_partition/
    ├── date_partition/
    └── multi_partition/
```

## GitHub Actions CI/CD Guide

The repo contains the automated workflows for the DAT535 project. These workflows use GitHub Actions to schedule data pipelines, execute Spark jobs, and deploy code updates.

**Important**: These pipelines are designed to execute on **self-hosted runners** configured with Apache Spark and Java.

**For the full dev/prod concepts, GitHub Environments setup, and hands-on exercise, see [project_cicd_guide.md](project_cicd_guide.md).**

### Available Workflows

We have configured the following automated processes:

#### Pipeline ([pipeline.yml](.github/workflows/pipeline.yml))

- **Triggers**:
  - Scheduled cron job (monthly, 1st of the month at 00:00 UTC: `0 0 1 * *` which can be changed).
  - Manual dispatch (workflow_dispatch).
  - Push to `main` is defined in the file but currently commented out.

- **Key Tasks**:
  - Checks out the repository code.
  - Activates the Python environment (`source ~/spark-env/bin/activate`).
  - Sets environment variables (`SPARK_HOME=/opt/spark`, `JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64`).
  - Executes all pipelines via `python $GITHUB_WORKSPACE/run_pipeline.py all`.

### Infrastructure & Environment Setup

These workflows use `runs-on: self-hosted` targeting self-hosted infrastructure equipped with PySpark.

#### Self-Hosted Runner Requirements

The runner environment requires the following predefined paths and dependencies:

- **Python Virtual Environment**: `~/spark-env/`
- **Spark Home**: `/opt/spark`
- **Java Home**: `/usr/lib/jvm/java-8-openjdk-amd64`

**⚠️ Note for Personal Forks:**
If you fork this repository to your personal GitHub account, you will need to set up a self-hosted runner with Spark and Java installed.

### Setting up a Self-Hosted Runner

To execute these pipelines on your own infrastructure (e.g., your VM), follow these steps:

#### Step 1: Register and Start Runner

1. Go to your repository on GitHub.
2. Navigate to **Settings** > **Actions** > **Runners** > **New self-hosted runner**.
3. Select the operating system (linux) and architecture matching (x64) your runner host.
4. Execute the configuration commands provided by GitHub on the VM:

```bash
# Create a folder
mkdir actions-runner && cd actions-runner

# Download the runner package (Get the specific link for your OS from GitHub UI > Settings > Actions > Runners)
curl -o actions-runner-osx-x64-2.337.0.tar.gz -L https://github.com/actions/runner/releases/download/v2.337.0/actions-runner-osx-x64-2.337.0.tar.gz

# Extract
tar xzf ./actions-runner-osx-x64-2.337.0.tar.gz

# Configure (You will need the token from the GitHub UI)
./config.sh --url https://github.com/OWNER/REPO --token YOUR_TOKEN

# Start the runner
# To keep the runner alive after closing the terminal, install as a service:
sudo ./svc.sh install 
sudo ./svc.sh start
```

#### Step 2: Triggering Manually

You can test a pipeline without waiting for the schedule:

1. Go to the **Actions** tab.
2. Select a workflow (e.g., "Pipeline") from the left sidebar.
3. Click the **Run workflow** dropdown button on the right.
4. Click **Run workflow**.

### CI/CD Troubleshooting

- **Virtual Environment Not Found**: Ensure `~/spark-env/bin/activate` exists on the self-hosted runner.
- **Java / Spark Path Mismatch**: Verify `JAVA_HOME` and `SPARK_HOME` paths on your runner match the environment settings.
- **Permission Denied**: If `run_pipeline.py` fails to run, make it executable via `git update-index --chmod=+x run_pipeline.py`.
