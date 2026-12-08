import os
from pathlib import Path
from xml.etree import ElementTree as ET

home = Path(os.environ["CLIMATE_HOME"]).resolve()
conf = Path(os.environ["HADOOP_CONF_DIR"])
settings = {
    "core-site.xml": {"fs.defaultFS": "hdfs://127.0.0.1:9000"},
    "hdfs-site.xml": {
        "dfs.replication": "1",
        "dfs.namenode.name.dir": (home / "hdfs/name").as_uri(),
        "dfs.datanode.data.dir": (home / "hdfs/data").as_uri(),
        "dfs.namenode.http-address": "127.0.0.1:9870",
        "dfs.datanode.address": "127.0.0.1:9866",
        "dfs.datanode.http.address": "127.0.0.1:9864",
        "dfs.datanode.ipc.address": "127.0.0.1:9867",
        "dfs.datanode.hostname": "127.0.0.1",
    },
}
for filename, values in settings.items():
    current = ET.parse(conf / filename).getroot()
    existing = {item.findtext("name"): item.findtext("value") for item in current.findall("property")}
    if existing and any(existing.get(key) != value for key, value in values.items()):
        raise SystemExit(f"Preserving existing Hadoop configuration in {conf / filename}.")
    if existing:
        continue
    for key, value in values.items():
        prop = ET.SubElement(current, "property")
        ET.SubElement(prop, "name").text = key
        ET.SubElement(prop, "value").text = value
    ET.indent(current)
    ET.ElementTree(current).write(conf / filename, encoding="utf-8", xml_declaration=True)