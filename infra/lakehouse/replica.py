"""Exercise encrypted archive recovery on two temporary HDFS DataNodes, one host."""

import json
import os
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from infra.k8s.scripts.cluster import RUNS, dedicated_cluster, minio
from infra.k8s.scripts.rpki_demo import SOURCE
from lake.client import s3_client
from spark.common.config import SparkConfig
from spark.common.runtime import create_session


def drill(hadoop, cluster, root, lake):
    fs = cluster.getFileSystem()
    path = hadoop.fs.Path
    client = s3_client(lake)
    cipher = AESGCM(AESGCM.generate_key(bit_length=256))
    items = json.loads(SOURCE.read_text())["artifacts"]
    restore = f"restore-{uuid4().hex}"
    total = 0

    def read(key):
        with client.get_object(Bucket=lake.bucket, Key=key)["Body"] as body:
            return body.read()

    def replicas(remote):
        blocks = fs.getFileBlockLocations(
            fs.getFileStatus(remote), 0, fs.getFileStatus(remote).getLen()
        )
        return [len(set(block.getNames())) for block in blocks]

    for day, item in enumerate(items, 1):
        key = lake.object_key(f"source/{day}.xz")
        payload = read(key)
        if sha256(payload).hexdigest() != item["sha256"]:
            raise ValueError("Unexpected MinIO input")
        total += len(payload)
        nonce = os.urandom(12)
        local = root / f"{day}.aes"
        local.write_bytes(nonce + cipher.encrypt(nonce, payload, key.encode()))
        remote = path("/" + local.name)
        fs.copyFromLocalFile(path(local.as_uri()), remote)
        if replicas(remote) != [2]:
            raise ValueError("Two distinct replicas required for each single-block file")
        local.unlink()

    node = cluster.getDataNodes().get(0).getDatanodeId()
    cluster.stopDataNode(0)
    cluster.setDataNodeDead(node)
    for day, item in enumerate(items, 1):
        remote = path(f"/{day}.aes")
        if replicas(remote) != [1]:
            raise ValueError("Expected one remaining replica")
        local = root / f"survivor-{day}"
        fs.copyToLocalFile(remote, path(local.as_uri()))
        blob = local.read_bytes()
        aad = lake.object_key(f"source/{day}.xz").encode()
        if day == 1:
            try:
                cipher.decrypt(blob[:12], blob[12:-1] + bytes([blob[-1] ^ 1]), aad)
            except InvalidTag:
                pass
            else:
                raise ValueError("Tamper check failed")
        key = f"{restore}/{day}.xz"
        client.put_object(
            Bucket=lake.bucket, Key=key, Body=cipher.decrypt(blob[:12], blob[12:], aad)
        )
        if sha256(read(key)).hexdigest() != item["sha256"]:
            raise ValueError("Restored archive mismatch")
    return dict(
        files=len(items),
        bytes=total,
        replicas=[2, 1],
        sha256_matches=len(items),
        tamper_rejected=True,
        scope="MinIO source archives, temporary AES-GCM key, one JVM and host",
    )


def main():
    dedicated_cluster()
    latest = max(RUNS.glob("demo-*/mart.json"), key=lambda f: f.stat().st_mtime)
    with (
        TemporaryDirectory(prefix="cs-replica-", dir="/tmp") as tmp,
        minio(latest.parent.name[5:]) as lake,
    ):
        root = Path(tmp)
        config = SparkConfig(master="local[2]", driver_memory="768m", runtime_dir=root / "spark")
        spark = create_session(config, kafka=False, profile="batch")
        try:
            hadoop = spark._jvm.org.apache.hadoop
            conf = hadoop.hdfs.HdfsConfiguration()
            conf.set("hdfs.minidfs.basedir", str(root / "hdfs"))
            conf.setInt("dfs.replication", 2)
            conf.setInt("dfs.heartbeat.interval", 1)
            cluster = (
                hadoop.hdfs.MiniDFSCluster.Builder(conf)
                .numDataNodes(2)
                .storagesPerDatanode(1)
                .build()
            )
            try:
                cluster.waitActive()
                report = drill(hadoop, cluster, root, lake)
            finally:
                cluster.shutdown()
        finally:
            spark.stop()
    (latest.parent / "replica.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
