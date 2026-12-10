"""Upload, process or benchmark an expanded ERA5 snapshot with genuine HDFS and PySpark."""
import argparse
import logging
import os
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F

import config as cfg
from src import analytics
from src.hourly_download import manifest, source_fingerprint
from src.hourly_ingest import filesystem, hdfs_stats, upload
from src.hourly_processing import clean_hourly, coverage_summary, daily_from_hourly, read_hourly
from src.profiles import hourly_profile
from src.spark_pipeline import export_parquet, processing_lock, spark_session, write_csv
from src.storage import read_json, write_json

LOG = logging.getLogger(__name__)


def shuffle_partitions():
    value = int(os.getenv("CLIMATESCOPE_HOURLY_SHUFFLE_PARTITIONS", "16"))
    if value < 1:
        raise ValueError("Configure at least one hourly Spark shuffle partition.")
    return value


def spark_for_hourly():
    return spark_session("ClimateScope ERA5 hourly", shuffle_partitions())


def save_hours(cleaned, path):
    shards = F.pmod(F.xxhash64("city"), F.lit(4))
    (cleaned.repartition(shuffle_partitions(), F.col("year"), shards).write
     .option("compression", "snappy").partitionBy("year").parquet(path))


def process(profile, *, allow_partial=False, upload_only=False, source=None):
    with processing_lock(profile.output):
        return process_locked(profile, allow_partial=allow_partial, upload_only=upload_only, source=source)


def process_locked(profile, *, allow_partial, upload_only, source):
    spark = spark_for_hourly()
    run_id = uuid4().hex
    started_at = datetime.now(UTC).isoformat()
    stage = None
    try:
        ingest_started = time.monotonic()
        ingested = upload(profile, spark, allow_partial=allow_partial, source=source)
        upload_seconds = round(time.monotonic() - ingest_started, 2)
        if upload_only:
            return {"source_record_count": ingested["source"]["record_count"], "raw": ingested["storage"],
                    "source_sha256": ingested["source_sha256"]}
        started = time.monotonic()
        root = ingested["root"]
        stage, final = f"{root}/.run-{run_id}", f"{root}/runs/{run_id}"
        fs, jpath = filesystem(spark, root)
        source = read_hourly(spark, ingested["files"])
        input_partitions = source.rdd.getNumPartitions()
        cleaned, rejects, quality, marked = clean_hourly(source, profile)
        if quality["raw_count"] != ingested["source"]["record_count"]:
            raise RuntimeError("Source record count differs from the verified HDFS snapshot manifest.")
        print(f"Spark read {quality['raw_count']:,} hourly records across {input_partitions} input partitions.", flush=True)
        clean_location = f"{stage}/processed/clean_hourly"
        save_hours(cleaned, clean_location)
        rejects.coalesce(2).write.parquet(f"{stage}/processed/rejected_hours")
        run_parent = profile.output / "runs"
        run_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=run_parent, prefix=".staging-") as work:
            work = Path(work)
            write_csv(source.limit(12), work / "raw_preview.csv")
            write_csv(rejects.limit(12), work / "rejected_preview.csv")
            marked.unpersist()
            hourly = spark.read.parquet(clean_location)
            daily, coverage = daily_from_hourly(hourly, profile)
            coverage = coverage.persist(StorageLevel.DISK_ONLY)
            quality = coverage_summary(coverage, quality, profile)
            coverage.repartition(4).write.parquet(f"{stage}/processed/day_coverage")
            if not quality["daily_count"]:
                raise ValueError("No complete city-days are available. Hourly rejects and day coverage are retained in HDFS staging.")
            daily = daily.persist(StorageLevel.DISK_ONLY)
            daily_location = f"{stage}/processed/daily_weather"
            daily.coalesce(1).write.parquet(daily_location)
            export_parquet(fs, jpath, daily_location, work / "clean_weather.parquet")
            months = analytics.monthly(daily).persist(StorageLevel.DISK_ONLY)
            write_csv(months.orderBy(*analytics.MONTH), work / "monthly_aggregates.csv")
            for name, result in analytics.build(months).items():
                result.coalesce(1).write.parquet(f"{stage}/analytics/{name}")
                write_csv(result, work / f"{name}.csv")
            write_json(work / "data_quality.json", quality)
            clean_stats = hdfs_stats(fs, jpath, [clean_location])
            processed_stats = hdfs_stats(fs, jpath, [f"{stage}/processed", f"{stage}/analytics"])
            raw_stats = ingested["storage"]
            metadata = {
                "profile": "expanded", "run_id": run_id, "status": "success", "processed_at": datetime.now(UTC).isoformat(),
                "duration_seconds": round(time.monotonic() - started, 2), "upload_seconds": upload_seconds,
                "spark_version": spark.version, "spark_master": spark.sparkContext.master,
                "spark_partitions": {"input": input_partitions, "shuffle": shuffle_partitions(),
                                     "clean_hourly_files": clean_stats["parquet_files"]},
                "source_sha256": ingested["source_sha256"], "source_dataset": ingested["source"],
                "raw_count": quality["raw_count"], "clean_count": quality["clean_count"],
                "daily_count": quality["daily_count"], "hdfs_source": f"{root}/raw",
                "hdfs_run": final, "hdfs_clean_hourly": f"{final}/processed/clean_hourly",
                "raw_storage": raw_stats, "clean_hourly_storage": clean_stats, "processed_storage": processed_stats,
                "compression_ratio": raw_stats["bytes"] / clean_stats["bytes"],
                "input_and_output_blocks": raw_stats["blocks"] + processed_stats["blocks"],
            }
            write_json(work / "pipeline_metadata.json", metadata)
            fs.mkdirs(jpath(f"{root}/runs"))
            if not fs.rename(jpath(stage), jpath(final)):
                raise RuntimeError(f"Could not publish HDFS run {final}.")
            os.replace(work, run_parent / run_id)
            write_json(profile.output / "current.json", {"run_id": run_id})
        write_json(profile.output / "last_attempt.json", metadata)
        return metadata
    except Exception as exc:
        if not upload_only:
            write_json(profile.output / "last_attempt.json", {"status": "failed", "run_id": run_id,
                       "started_at": started_at, "error": str(exc)[:1500], "hdfs_staging": stage})
        raise
    finally:
        spark.stop()


def newer_snapshot(published, candidate):
    current_paths = {batch["path"] for batch in published["source_dataset"]["batches"]}
    candidate_paths = {batch["path"] for batch in candidate["batches"]}
    return current_paths <= candidate_paths and published["source_sha256"] != source_fingerprint(candidate)


def start_from_cache(profile, *, allow_partial=False):
    from src.dashboard_utils import load_months, read_current

    try:
        run = read_current(profile)
        load_months(run / "monthly_aggregates.csv")
        published = read_json(run / "pipeline_metadata.json")
    except (FileNotFoundError, ValueError, KeyError):
        published = None
    if published is None:
        source = manifest(profile, require_complete=not allow_partial)
        return process(profile, allow_partial=allow_partial, source=source)
    try:
        source = manifest(profile, require_complete=False)
        if newer_snapshot(published, source):
            return process(profile, allow_partial=True, source=source)
    except Exception as exc:
        LOG.exception("Hourly startup refresh failed")
        print(f"Hourly refresh failed. Opening the previous verified run. {exc}", flush=True)
    return {"run_id": published["run_id"], "raw_count": published["raw_count"], "status": "published"}


def benchmark(profile):
    from src.dashboard_utils import read_current

    run = read_current(profile)
    metadata = read_json(run / "pipeline_metadata.json")
    spark = spark_for_hourly()
    try:
        start = time.monotonic()
        hourly = spark.read.parquet(metadata["hdfs_clean_hourly"])
        daily, _ = daily_from_hourly(hourly, profile)
        daily = daily.persist(StorageLevel.DISK_ONLY)
        count = daily.count()
        months = analytics.monthly(daily).persist(StorageLevel.DISK_ONLY)
        # Materialize every metric to prevent column pruning from timing an empty projection.
        totals = {}
        for name, frame in analytics.build(months).items():
            numeric = [field for field, kind in frame.dtypes if kind in ("int", "bigint", "double")]
            row = frame.agg(F.count("*").alias("rows"), *(F.sum(field).alias(field) for field in numeric)).first()
            totals[name] = row.asDict()
        result = {"master": spark.sparkContext.master, "run_id": metadata["run_id"],
                  "source_sha256": metadata["source_sha256"], "hourly_count": metadata["clean_count"],
                  "daily_count": count, "shuffle_partitions": shuffle_partitions(),
                  "seconds": round(time.monotonic() - start, 3), "totals": totals,
                  "stage": "HDFS cleaned hourly read, daily aggregation and six analytical operations"}
        mode = spark.sparkContext.master.replace("[", "-").replace("]", "")
        write_json(run / f"benchmark-{mode}.json", result)
        return result
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-partial", action="store_true", help="Process only verified cached batches and disclose coverage.")
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--upload-only", action="store_true")
    commands.add_argument("--benchmark", action="store_true", help="Time the published hourly-to-analytics stage without publishing.")
    commands.add_argument("--startup", action="store_true", help="Reuse the published run or process a larger verified cache.")
    args = parser.parse_args()
    cfg.LOGS.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(filename=cfg.LOGS / "hourly-pipeline.log", level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        profile = hourly_profile()
        if args.benchmark:
            result = benchmark(profile)
        elif args.startup:
            result = start_from_cache(profile, allow_partial=args.allow_partial)
        else:
            result = process(profile, allow_partial=args.allow_partial, upload_only=args.upload_only)
        print({key: val for key, val in result.items() if key not in {"source_dataset", "totals"}}, flush=True)
    except Exception as exc:
        LOG.exception("Hourly pipeline failed")
        parser.exit(1, f"Hourly pipeline failed: {exc}\nDetails: {cfg.LOGS / 'hourly-pipeline.log'}\n")


if __name__ == "__main__":
    main()
