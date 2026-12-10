import argparse
import csv
import io
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import config as cfg
from src.download_data import dataset_info
from src.storage import sha256


class HDFSError(RuntimeError):
    pass


def command(*args, timeout=45, check=True):
    if not shutil.which("hdfs"):
        raise HDFSError("Hadoop is unavailable. Set HADOOP_HOME and PATH, or use the startup script.")
    try:
        result = subprocess.run(["hdfs", *args], text=True, encoding="utf-8", errors="replace",
                                capture_output=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise HDFSError(f"HDFS command could not finish: {exc}") from exc
    if check and result.returncode:
        raise HDFSError(result.stderr.strip() or result.stdout.strip() or f"HDFS exit {result.returncode}")
    return result


def address():
    uri = cfg.HDFS_URI or command("getconf", "-confKey", "fs.defaultFS").stdout.strip()
    parts = urlsplit(uri)
    if parts.scheme != "hdfs" or not parts.hostname or parts.path not in ("", "/") or parts.query or parts.fragment:
        raise HDFSError(f"Configure a genuine hdfs:// NameNode endpoint. Current value: {uri}")
    return uri.rstrip("/")


def status():
    uri = address()
    report = command("dfsadmin", "-fs", uri, "-report", timeout=15).stdout
    safe = command("dfsadmin", "-fs", uri, "-safemode", "get", timeout=15).stdout.strip()
    count = re.search(r"Live datanodes \((\d+)\)", report)
    return {"address": uri, "live_nodes": int(count[1]) if count else None,
            "safe_mode": safe, "report": report}


def listing():
    uri = address()
    return {
        "Recursive listing": command("dfs", "-ls", "-R", uri + cfg.HDFS_BASE).stdout,
        "Storage usage": command("dfs", "-du", "-h", uri + cfg.HDFS_BASE).stdout,
        "Directory and file counts": command("dfs", "-count", "-h", uri + cfg.HDFS_BASE).stdout,
    }


def upload():
    info = dataset_info(cfg.RAW)
    uri = address()
    destination = uri + cfg.HDFS_RAW
    command("dfs", "-mkdir", "-p", destination.rsplit("/", 1)[0])
    result = command("dfs", "-put", "-f", str(cfg.RAW), destination)
    _, checksum = download(expected=info["sha256"])
    return {"uri": destination, "sha256": checksum, "count": info["record_count"],
            "output": result.stdout.strip()}


def download(expected=None, uri=None):
    with tempfile.TemporaryDirectory(prefix="climatescope-hdfs-") as location:
        local = Path(location) / "weather_data.csv"
        command("dfs", "-get", uri or address() + cfg.HDFS_RAW, str(local))
        checksum = sha256(local)
        if expected and checksum != expected:
            raise HDFSError(f"Downloaded SHA-256 differs from expected SHA-256: {checksum}")
        return local.read_bytes(), checksum


def preview(limit=12, uri=None):
    uri = uri or address() + cfg.HDFS_RAW
    process = subprocess.Popen(["hdfs", "dfs", "-cat", uri],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # An OS-level deadline bounds the Java command independently of line buffering.
    try:
        raw, errors = process.communicate(timeout=30) if os.name != "posix" else _bounded_read(process)
    except subprocess.TimeoutExpired as exc:
        process.kill()
        process.communicate()
        raise HDFSError("HDFS preview timed out.") from exc
    if not raw:
        raise HDFSError(errors.decode("utf-8", "replace").strip() or "The HDFS dataset is empty.")
    return list(csv.DictReader(io.StringIO(raw.decode("utf-8", "replace"))))[:limit]


def _bounded_read(process):
    import selectors
    import time
    selector = selectors.DefaultSelector()
    streams = {process.stdout: bytearray(), process.stderr: bytearray()}
    deadline = time.monotonic() + 30
    try:
        for stream in streams:
            selector.register(stream, selectors.EVENT_READ)
        while selector.get_map() and streams[process.stdout].count(b"\n") < 51:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(process.args, 30)
            for key, _ in selector.select(remaining):
                chunk = os.read(key.fd, 8192)
                if chunk:
                    streams[key.fileobj].extend(chunk)
                else:
                    selector.unregister(key.fileobj)
        lines = bytes(streams[process.stdout]).splitlines()[:51]
        return b"\n".join(lines), bytes(streams[process.stderr])
    finally:
        selector.close()
        if process.poll() is None:
            process.terminate()
        process.communicate(timeout=4)


def demo():
    print(upload())
    uri = address()
    raw = uri + cfg.HDFS_RAW
    namespace = f"{uri}{cfg.HDFS_BASE}/demo-{uuid4().hex}"
    command("dfs", "-mkdir", namespace)
    copied = f"{namespace}/weather_data.csv"
    try:
        command("dfs", "-cp", raw, copied)
        print(command("dfs", "-ls", "-R", namespace).stdout)
        for name, output in listing().items():
            print(name, output)
        print(status()["report"])
        print(preview(3))
    finally:
        if command("dfs", "-test", "-e", copied, check=False).returncode == 0:
            command("dfs", "-rm", copied)
        command("dfs", "-rmdir", namespace)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ClimateScope HDFS operations")
    parser.add_argument("action", choices=["upload", "status", "demo"])
    args = parser.parse_args()
    try:
        print(globals()[args.action]())
    except (HDFSError, OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")