# ClimateScope

ClimateScope analyses historical temperature, rainfall and humidity using hourly ERA5 records for 50 Indian cities. Open-Meteo supplies ERA5 historical reanalysis estimates. The project stores real CSV data on single-node Hadoop HDFS, processes it with PySpark, exports Parquet and presents interactive charts in Streamlit and Plotly.

## Start the installed application

Run this from the cloned project directory in Ubuntu or WSL. Keep the terminal open while using the dashboard.

```bash
bash scripts/start.sh
```

Open [ClimateScope](http://localhost:8501). On a cold start, HDFS may take about 35 seconds to leave safe mode. Startup checks the verified cache and publishes new batches when they extend the current run. If a refresh fails, the last successful results remain available. For a new installation, follow the hourly download and processing steps below first. Each teammate gets a separate local HDFS instance and dataset cache. Use `Ctrl+C` to stop Streamlit. In Ubuntu, stop the dedicated Hadoop daemons with `bash scripts/stop_hadoop.sh` when finished.

## Hourly dataset

The dashboard opens the 50-city ERA5 archive directly. The default scope is 1 January 2016 through 31 December 2025 in Asia/Kolkata, with a target of 4,383,600 hourly records and 182,650 complete city-days. Coordinates and GeoNames IDs are in [cities_era5.json](cities_era5.json). The original five locations retain their coordinates after comparison against the GeoNames gazetteer. [GeoNames data export](https://download.geonames.org/export/dump/)

From the project directory in WSL, with the existing Hadoop and Python environment installed:

```bash
source scripts/env.sh
python -m src.hourly_download
python -m src.hourly_download --status
bash scripts/start_hadoop.sh
bash scripts/run_pipeline.sh --upload-only
bash scripts/run_pipeline.sh
python -m src.validate_results
bash scripts/start.sh
```

Open-Meteo weights the requests by date span, variables, models and locations. City-year batches are checksum-verified and reused. The downloader records weighted attempts in a persistent quota journal and enforces rolling limits. The full default job needs more than one free quota day. Exit code 75 means the downloader paused for a quota limit. When the window resets, rerun the same download command. Progress appears per batch, and an interrupted run resumes from verified files. [Open-Meteo usage limits](https://open-meteo.com/en/terms) · [Weighted API calls](https://open-meteo.com/en/pricing#plans)

To process available batches before the full scope is available, pass `--allow-partial` to either hourly pipeline command above. For example:

```bash
bash scripts/run_pipeline.sh --upload-only --allow-partial
bash scripts/run_pipeline.sh --allow-partial
python -m src.validate_results
bash scripts/start.sh
```

The downloader fills the timeline city by city, so later years can become available before the entire archive is finished. The year filter only offers years with complete city-days in the published run. Open **Year-by-year data coverage** on Overview to see the expected and downloaded hours and the number of cities represented for each year. To run independently while port 8501 is occupied, override `CLIMATESCOPE_PORT`.

### Scope, storage and aggregation

- Set `CLIMATESCOPE_HOURLY_CITIES` to comma-separated catalog names. Set `CLIMATESCOPE_HOURLY_START` and `CLIMATESCOPE_HOURLY_END` to inclusive ISO dates. Keep those settings the same across download, processing, validation and dashboard commands. An alternate catalog can use `CLIMATESCOPE_HOURLY_CATALOG`.
- Hourly CSV files are cached under `data/hourly/raw` by city and year. `CLIMATESCOPE_HOURLY_DATA` can point to another compatible filesystem location. Under the default HDFS configuration, expanded scopes live under `/climatescope-hourly/<scope-id>`, with immutable checksum-addressed raw files and immutable processed runs. Upload rechecks each HDFS batch against its local SHA-256.
- The hourly variables are ERA5 `temperature_2m` in °C, `rain` in mm and `relative_humidity_2m` in percent. The loader verifies the archive time grid and preserves null weather values. Spark removes repeated identical lines and quarantines conflicting city-hour rows, malformed values, missing variables and invalid timestamps or coordinates.
- Each city-day needs 24 distinct valid hourly records for analytics. Day coverage separately records days with 1–23 valid hours and days with zero. Daily rainfall sums the preceding-hour rain increments using the API's Asia/Kolkata timestamp labels. Daily temperature extrema are the lowest and highest sampled hourly temperatures. The archived demo uses Open-Meteo's original daily series.
- Hourly Parquet is Snappy-compressed and partitioned by year, with multiple writer partitions for larger years. Dashboard queries use precomputed monthly sums, counts and extrema. The default Spark settings remain `local[2]` and a 2 GB driver. Use `CLIMATESCOPE_SPARK_MASTER`, `CLIMATESCOPE_SPARK_MEMORY` or `CLIMATESCOPE_HOURLY_SHUFFLE_PARTITIONS` for tuning.
- The independent validator stages published hourly Parquet from HDFS in a temporary directory and reads batches of at most 32,768 hourly rows. It verifies day coverage and the daily calculations, then checks all six analyses and selected dashboard filters.

To benchmark the published snapshot, run the same HDFS read, daily aggregation and six analyses with each Spark master. The benchmark keeps the published run unchanged and records measured times in that run's local directory.

```bash
for threads in 1 2 4; do
  CLIMATESCOPE_SPARK_MASTER="local[$threads]" python -m src.hourly_pipeline --benchmark
done
```

## One-time setup for another installation

Use Ubuntu 24.04 on WSL2 or native Ubuntu. On Windows, open your Ubuntu distribution from the Start menu. Inside Ubuntu, install the prerequisites if needed.

```bash
sudo apt update
sudo apt install git python3 python3-venv openjdk-17-jdk curl tar gzip coreutils util-linux iproute2
```
Clone the repository from Ubuntu. If access is restricted, accept your GitHub invitation and authenticate Git before cloning.

```bash
git clone https://github.com/mayankvyas1306/ClimateScope.git
cd ClimateScope
bash scripts/setup_environment.sh
bash scripts/setup_hadoop.sh
```

The Python environment, Hadoop release, daemon files and HDFS block storage live under `~/.local/share/climatescope` on native Linux storage. The installer verifies Apache's archive SHA-512 and preserves existing Hadoop settings. PySpark 3.5.8 runs with Java 17 and its bundled Hadoop 3.3 client. This project exercised Hadoop 3.4.3 NameNode and DataNode on OpenJDK 17. Apache identifies 3.5 as the first release with full Java 17 support, so treat this as a verified HDFS configuration for this project. Set `JAVA_HOME` if Java 17 lives at a different path. [Spark runtime documentation](https://spark.apache.org/docs/3.5.8/) · [Hadoop Java support](https://hadoop.apache.org/docs/current3/)

Only for a new dedicated installation, review the two HDFS storage directories below `~/.local/share/climatescope/hdfs`. Explicitly approve initializing the empty NameNode before running the initialization command. The script refuses existing storage and uses noninteractive format without force.

```bash
bash scripts/init_namenode.sh --approve-new
source scripts/env.sh
python -m src.hourly_download
bash scripts/start.sh --allow-partial
```

## Archived five-city demo and CSV import

The archived daily dataset, HDFS directories and published runs are available through the command line. Run these commands from the Ubuntu project directory.

```bash
source scripts/env.sh
bash scripts/start_hadoop.sh
hdfs getconf -confKey fs.defaultFS
hdfs dfsadmin -report
python -m src.download_data
python -m src.hdfs_utils upload
bash scripts/hdfs_demo.sh
CLIMATESCOPE_PROFILE=demo bash scripts/run_pipeline.sh
CLIMATESCOPE_PROFILE=demo python -m src.validate_results
```

The downloader caches validated API responses and records timezone, source, ERA5 model, city/grid coordinates, coverage and dataset SHA-256. Rain uses `rain_sum` in mm. Humidity uses the daily mean in percent, with a complete 24-hour humidity average as fallback if the API rejects the daily variable. Temperatures are in °C. The downloaded data is licensed CC BY 4.0. [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)

If Open-Meteo is unavailable, import a real UTF-8 CSV with the exact header below, one daily record per physical line, ISO dates, Asia/Kolkata dates and equivalent units. Declare the source and attribution. An explicit import replaces the active local source CSV. Keep a separate copy if you want to retain the prior file.

```text
date,city,latitude,longitude,temperature_mean,temperature_max,temperature_min,rainfall,humidity
```

```bash
python -m src.download_data --import-csv /absolute/path/weather.csv --source 'Provider, real model and attribution'
CLIMATESCOPE_PROFILE=demo bash scripts/run_pipeline.sh
CLIMATESCOPE_PROFILE=demo python -m src.validate_results
```

## Outputs and analysis

The hourly profile stores source CSVs under `/climatescope-hourly/<scope-id>/raw` and Parquet under the `processed` and `analytics` directories of each HDFS run. Published local results are under `data/hourly/profiles/<scope-id>/output/runs/<run-id>`, with validation under the profile's `validation` directory. Each published run includes report CSVs, monthly statistics, cleaned daily Parquet, bounded previews, quality JSON and run metadata. Earlier successful runs remain readable after failures.

The six analyses cover monthly temperature, seasonal weather, rainfall, humidity, city comparison and yearly trends. Monthly sums and counts support exact filter recombination. Rainy days use a threshold of 2.5 mm. Seasons group January–February as Winter, March–May as Summer / Pre-monsoon, June–September as Monsoon, and October–December as Post-monsoon. Local onset and withdrawal vary city to city. Combined rainfall sums across selected cities. City-day counts use each city's valid daily records. Year-over-year changes require consecutive years and use the selected seasons.

## Test and troubleshoot

```bash
bash scripts/run_tests.sh
# With the hourly dashboard and HDFS running
CLIMATESCOPE_TEST_HOURLY_DATA="$PWD/data/hourly" bash scripts/run_tests.sh --live tests/test_dashboard.py tests/test_hourly.py
```

The default suite uses labelled fixtures. The hourly live tests check the published snapshot in HDFS, its independent Pandas validation and the running dashboard. For the legacy live tests in `tests/test_hdfs_integration.py`, use a separate `CLIMATESCOPE_DATA` containing the demo data and a dedicated test `CLIMATESCOPE_HDFS_BASE`. Results go to `logs/pytest-results.xml`. Hadoop daemon logs are in `~/.local/share/climatescope/logs`.

- If HDFS is disconnected, run `hdfs getconf -confKey fs.defaultFS` and `hdfs dfsadmin -report`. Verify the expected URI and one live DataNode. Let HDFS exit safe mode before uploading.
- If Spark fails, check Java 17, the native Linux virtual environment, and `logs/hourly-pipeline.log`. The local defaults are `local[2]` and a 2 GB driver.
- If Streamlit's port is occupied, run `CLIMATESCOPE_PORT=8502 bash scripts/start.sh`. From Windows check `curl.exe http://127.0.0.1:8501/_stcore/health` using the chosen port.
- For a separately managed cluster, set `HADOOP_HOME`, `HADOOP_CONF_DIR`, optionally `CLIMATESCOPE_HDFS_URI` and `CLIMATESCOPE_HDFS_BASE`, then use `run_pipeline.sh` and `run_app.sh` with that cluster already running.

See [TASKS.md](TASKS.md) for acceptance evidence and [AI_PROMPTS.md](docs/AI_PROMPTS.md) for the assistance record.
## Project layout

| Path | Contents |
| --- | --- |
| `app.py` and `config.py` | Streamlit entry point and runtime settings |
| `src/` | Acquisition, HDFS tools, Spark pipeline, independent validation and UI helpers |
| `src/views/` | Overview, Weather Analytics, HDFS Explorer and Data Quality |
| `scripts/` | WSL setup, daemon lifecycle, startup, demonstration and tests |
| `tests/` | Known-answer fixtures and automated unit, HDFS and dashboard tests |
| `data/` | Real source CSV and provenance, published Spark runs and validation exports |
| `docs/` and `logs/` | AI assistance log, live screenshots and actual test evidence |

[Archived daily Overview screenshot](docs/screenshots/overview.jpg) · [Archived daily Weather Analytics screenshot](docs/screenshots/analytics.jpg)
