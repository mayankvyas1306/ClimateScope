"""Upload verified source data, run Spark over HDFS and publish validated structure."""
import argparse
import csv
import fcntl
import logging
import os
import shutil
import tempfile
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import SparkSession

import config as cfg
from src import analytics, cleaning, hdfs_utils
from src.storage import read_json, sha256, write_json

LOG = logging.getLogger(__name__)


def spark_session(name="ClimateScope", shuffle_partitions=4):
    session = (SparkSession.builder.master(cfg.SPARK_MASTER).appName(name)
               .config("spark.driver.memory", cfg.SPARK_MEMORY)
               .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
               .config("spark.sql.session.timeZone", cfg.TIMEZONE)
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.ansi.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("WARN")
    return session


@contextmanager
def processing_lock(output=None):
    output = output if output is not None else cfg.OUTPUT
    output.mkdir(parents=True, exist_ok=True)
    with (output / ".pipeline.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("A ClimateScope pipeline or upload is already running.") from exc
        yield


def write_csv(frame, path):
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.writer(target)
        writer.writerow(frame.columns)
        writer.writerows(frame.toLocalIterator())


def export_parquet(fs, jpath, remote, local):
    files = fs.globStatus(jpath(f"{remote}/part-*.parquet"))
    if len(files) != 1:
        raise RuntimeError(f"Expected one bounded dataset part at {remote}, found {len(files)}.")
    fs.copyToLocalFile(False, files[0].getPath(), jpath(local.as_uri()), True)


def publish_hdfs(fs, path, root, stage, publish_local):
    moved, saved = [], []
    try:
        for directory in ("processed", "analytics"):
            live, previous = path(f"{root}/{directory}"), path(f"{stage}/old-{directory}")
            if fs.exists(live):
                if not fs.rename(live, previous):
                    raise RuntimeError(f"Could not preserve {live}.")
                saved.append((previous, live))
            staged = path(f"{stage}/{directory}")
            if not fs.rename(staged, live):
                raise RuntimeError(f"Could not publish {live}.")
            moved.append((staged, live))
        publish_local()
    except Exception:
        for staged, live in reversed(moved):
            if not fs.rename(live, staged):
                LOG.error("HDFS recovery needed at %s", live)
        for previous, live in reversed(saved):
            if not fs.rename(previous, live):
                LOG.error("Previous results preserved for recovery at %s", previous)
        raise


def run():
    with processing_lock():
        return execute()


def execute():
    started = time.monotonic()
    stamp = datetime.now(UTC).isoformat()
    run_id = uuid4().hex
    run_parent = cfg.OUTPUT / "runs"
    run_parent.mkdir(parents=True, exist_ok=True)
    try:
        provenance = read_json(cfg.PROVENANCE)
        if sha256(cfg.RAW) != provenance["sha256"]:
            raise ValueError("Raw dataset SHA-256 does not match its provenance. Import the real dataset explicitly.")
        cluster = hdfs_utils.status()
        if not cluster["live_nodes"] or "Safe mode is OFF" not in cluster["safe_mode"]:
            raise RuntimeError(f"HDFS requires an active DataNode and safe mode off. {cluster['safe_mode']}")
        upload = hdfs_utils.upload()
        uri = cluster["address"]
        root = uri + cfg.HDFS_BASE
        stage = f"{root}/.run-{run_id}"
        spark = spark_session()
        try:
            sc = spark.sparkContext
            jpath = sc._jvm.org.apache.hadoop.fs.Path
            fs = jpath(root).getFileSystem(sc._jsc.hadoopConfiguration())
            raw = cleaning.read_raw(spark, upload["uri"])
            cleaned, rejects, quality = cleaning.clean(raw)
            if not quality["clean_count"]:
                raise ValueError("Every input record was rejected. Inspect the dataset schema and values.")
            with tempfile.TemporaryDirectory(dir=run_parent, prefix=".staging-") as work:
                from pathlib import Path
                work = Path(work)
                clean_path = f"{stage}/processed/clean_weather"
                cleaned.coalesce(1).write.parquet(clean_path)
                rejects.coalesce(1).write.parquet(f"{stage}/processed/rejected_records")
                export_parquet(fs, jpath, clean_path, work / "clean_weather.parquet")
                write_csv(raw.select(*cfg.COLUMNS).limit(12), work / "raw_preview.csv")
                write_csv(rejects.limit(12), work / "rejected_preview.csv")
                months = analytics.monthly(cleaned).cache()
                write_csv(months.orderBy(*analytics.MONTH), work / "monthly_aggregates.csv")
                for name, result in analytics.build(months).items():
                    result.coalesce(1).write.parquet(f"{stage}/analytics/{name}")
                    write_csv(result, work / f"{name}.csv")
                write_json(work / "data_quality.json", quality)
                metadata = {
                    "run_id": run_id, "source_dataset": provenance, "source_sha256": upload["sha256"],
                    "hdfs_source": upload["uri"], "spark_version": spark.version,
                    "hadoop_client_version": sc._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
                    "raw_count": quality["raw_count"], "clean_count": quality["clean_count"],
                    "processed_at": datetime.now(UTC).isoformat(),
                    "duration_seconds": round(time.monotonic() - started, 2), "status": "success",
                    "files": sorted([p.name for p in work.iterdir()] + ["pipeline_metadata.json"]),
                }
                write_json(work / "pipeline_metadata.json", metadata)
                run_dir = run_parent / run_id

                def publish_local():
                    os.replace(work, run_dir)
                    write_json(cfg.OUTPUT / "current.json", {"run_id": run_id})

                publish_hdfs(fs, jpath, root, stage, publish_local)
                if not fs.delete(jpath(stage), True):
                    LOG.warning("Could not clear project staging directory %s", stage)
        finally:
            spark.stop()
    except Exception as exc:
        write_json(cfg.OUTPUT / "last_attempt.json", {
            "run_id": run_id, "started_at": stamp, "status": "failed", "error": str(exc)[:1500]})
        raise
    write_json(cfg.OUTPUT / "last_attempt.json", metadata)
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    cfg.LOGS.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(filename=cfg.LOGS / "pipeline.log", level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        result = run()
    except Exception as exc:
        LOG.exception("Spark pipeline failed")
        parser.exit(1, f"Pipeline failed: {exc}\nDetails: {cfg.LOGS / 'pipeline.log'}\n")
    print(f"Run {result['run_id']} | Spark {result['spark_version']} | "
          f"{result['clean_count']:,} valid / {result['raw_count']:,} source records")


if __name__ == "__main__":
    main()