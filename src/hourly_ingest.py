"""Copy a verified cache snapshot into immutable, checksum-addressed HDFS batches."""
from pathlib import Path

from src import hdfs_utils
from src.hourly_download import manifest, source_fingerprint
from src.storage import write_json


def filesystem(spark, uri):
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path
    return path(uri).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), path


def remote_path(root, info):
    relative = Path(info["path"])
    return f"{root}/raw/{relative.parent.as_posix()}/{relative.stem}-{info['sha256']}.csv"


def hdfs_stats(fs, path, files):
    size = blocks = count = parquet_files = 0
    for target in files:
        status = fs.getFileStatus(path(target))
        if status.isFile():
            size += status.getLen()
            blocks += len(fs.getFileBlockLocations(status, 0, status.getLen()))
            count += 1
            parquet_files += target.endswith(".parquet")
        else:
            entries = fs.listFiles(status.getPath(), True)
            while entries.hasNext():
                part = entries.next()
                size += part.getLen()
                blocks += len(part.getBlockLocations())
                count += 1
                parquet_files += part.getPath().getName().endswith(".parquet")
    return {"bytes": size, "blocks": blocks, "files": count, "parquet_files": parquet_files}


def upload(profile, spark, *, allow_partial, source=None):
    source = source if source is not None else manifest(profile, require_complete=not allow_partial)
    if not allow_partial and not source["complete"]:
        raise ValueError("The hourly cache is partial. Resume acquisition or use --allow-partial.")
    if not source["batches"]:
        raise ValueError("No verified hourly batches have been downloaded.")
    cluster = hdfs_utils.status()
    if not cluster["live_nodes"] or "Safe mode is OFF" not in cluster["safe_mode"]:
        raise RuntimeError(f"HDFS must have an active DataNode and exit safe mode. {cluster['safe_mode']}")
    root = cluster["address"] + profile.hdfs_base
    fs, path = filesystem(spark, root)
    digest = spark.sparkContext._jvm.org.apache.commons.codec.digest.DigestUtils
    files = []
    for info in source["batches"]:
        location = remote_path(root, info)
        target = path(location)
        if not fs.exists(target):
            fs.mkdirs(target.getParent())
            pending = path(location + ".pending")
            fs.copyFromLocalFile(False, True, path(str(profile.home / "raw" / info["path"])), pending)
            check_file(fs, digest, pending, info)
            if not fs.rename(pending, target):
                raise RuntimeError(f"Could not publish HDFS batch {location}.")
        else:
            check_file(fs, digest, target, info)
        files.append(location)
        if len(files) % 25 == 0 or len(files) == len(source["batches"]):
            print(f"HDFS verified {len(files)}/{len(source['batches'])} hourly CSV batches.", flush=True)
    upload_record = {"profile": profile.key, "source": source, "source_sha256": source_fingerprint(source), "files": files,
                     "storage": hdfs_stats(fs, path, files), "root": root}
    write_json(profile.output.parent / "uploaded.json", upload_record)
    return upload_record


def check_file(fs, digest, target, info):
    if fs.getFileStatus(target).getLen() != info["bytes"]:
        raise RuntimeError(f"HDFS size mismatch at {target}.")
    stream = fs.open(target)
    try:
        actual = digest.sha256Hex(stream)
    finally:
        stream.close()
    if actual != info["sha256"]:
        raise RuntimeError(f"HDFS SHA-256 mismatch at {target}.")
