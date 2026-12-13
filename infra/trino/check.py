"""Start a short-lived loopback Trino node and reconcile Spark's Parquet export."""

import json
import os
import shutil
import socket
import subprocess
import tempfile
from pathlib import Path
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import Request, urlopen

TRINO = Path(".cache/trino/trino-server-483").resolve()
JAVA = Path(os.getenv("TRINO_JAVA_HOME", ".tools/java25/Contents/Home")).resolve() / "bin/java"


def query(endpoint, sql):
    url = endpoint + "/v1/statement"
    data = sql.encode()
    rows = []
    deadline = monotonic() + 60
    while url:
        if not url.startswith(endpoint + "/") or monotonic() > deadline:
            raise RuntimeError("Unexpected Trino endpoint or query timeout")
        request = Request(url, data=data, headers={"X-Trino-User": "configstream"})
        with urlopen(request, timeout=15) as response:
            page = json.load(response)
        if "error" in page:
            raise RuntimeError(page["error"]["message"])
        rows.extend(page.get("data", []))
        data, url = None, page.get("nextUri")
    return page["id"], rows


def check(output, endpoint):
    spark = json.loads((output / "spark.json").read_text())
    statements = Path("infra/trino/profiles.sql").read_text().strip(";\n").split(";")
    schema, table, groups, totals = [query(endpoint, sql.strip()) for sql in statements]
    expected = spark["clusters"]["groups"]
    fields = ("prediction", "repositories", "files", "versions_per_file", "bytes_per_version")
    observed = [dict(zip(fields, row, strict=True)) for row in groups[1]]
    if observed != expected or totals[1] != [[375, 375, 6505]] or spark["graph"]["cross_asset"]:
        raise RuntimeError(f"TerraDS profile mismatch: {observed}, {totals}")
    return {
        "groups": observed,
        "rows_unique_repos_assets": totals[1][0],
        "query_ids": [item[0] for item in (schema, table, groups, totals)],
        "sources": spark["sources"],
        "result": "PASS",
    }


def run(output, root, *, lake=None, validate=check):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    endpoint = f"http://127.0.0.1:{port}"
    shutil.copytree("infra/trino", root / "etc")
    with (root / "etc/config.properties").open("a") as config:
        config.write(f"http-server.http.port={port}\ndiscovery.uri={endpoint}\n")
    hive = root / "etc/catalog/hive.properties"
    if lake is None:
        shutil.copytree(output / "profiles", root / "lake/profiles")
        with hive.open("a") as catalog:
            catalog.write(f"local.location={root}/lake\n")
        plugin = "hive"
    else:
        plugin = "iceberg"
        (root / "lake").mkdir()
        hive.unlink()
        (root / "etc/catalog/iceberg.properties").write_text(
            "connector.name=iceberg\niceberg.catalog.type=testing_file_metastore\n"
            "hive.metastore.catalog.dir=local:///metastore\n"
            f"fs.local.enabled=true\nlocal.location={root}/lake\n"
            "iceberg.register-table-procedure.enabled=true\n"
            "fs.s3.enabled=true\ns3.path-style-access=true\n"
            f"s3.endpoint={lake.endpoint}\ns3.region={lake.region}\n"
            f"s3.aws-access-key={lake.access_key}\ns3.aws-secret-key={lake.secret_key}\n"
        )
    (root / "plugin").mkdir()
    (root / "plugin" / plugin).symlink_to(TRINO / "plugin" / plugin)
    command = [
        str(JAVA),
        "-Xmx768m",
        "-XX:ActiveProcessorCount=2",
        "--add-modules=jdk.incubator.vector",
        "--enable-native-access=ALL-UNNAMED",
        "-Dconfig=etc/config.properties",
        "-cp",
        str(TRINO / "lib/*"),
        "io.trino.server.TrinoServer",
    ]
    log = output / "trino.log"
    with (
        log.open("w") as stream,
        subprocess.Popen(command, cwd=root, stdout=stream, stderr=subprocess.STDOUT) as node,
    ):
        try:
            deadline = monotonic() + 90
            while monotonic() < deadline:
                if node.poll() is not None:
                    break
                try:
                    with urlopen(endpoint + "/v1/info", timeout=2) as response:
                        info = json.load(response)
                except (URLError, TimeoutError, ConnectionError):
                    info = None
                if info and not info["starting"] and info["nodeVersion"]["version"] == "483":
                    return {"trino": "483", **validate(output, endpoint)}
                sleep(0.5)
            raise RuntimeError(f"Trino did not start, see {log}")
        finally:
            node.terminate()
            try:
                node.wait(timeout=8)
            except subprocess.TimeoutExpired:
                node.kill()


if __name__ == "__main__":
    output = Path(os.environ["TERRADS_OUTPUT"])
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        result = json.dumps(run(output, Path(tmp)), indent=2)
        (output / "trino.json").write_text(result + "\n")
        print(result)
