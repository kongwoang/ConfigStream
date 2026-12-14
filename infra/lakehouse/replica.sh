#!/usr/bin/env bash
# MiniDFSCluster uses Hadoop's test runtime, kept out of the application image.
set -euo pipefail
dir=.cache/hdfs-drill
mkdir -p "$dir"
jar() {
    local file="$dir/$1.jar"
    test -f "$file" || curl -fsSL --retry 2 "https://repo.maven.apache.org/maven2/$2.jar" -o "$file"
    echo "$3  $file" | shasum -a 256 -c -
}
jar cluster org/apache/hadoop/hadoop-client-minicluster/3.4.1/hadoop-client-minicluster-3.4.1 5b90be54a39d856f237a4530e25f62aea4b67c180c73b5cfb1aff35c502b2d29
jar junit-4.13.2 junit/junit/4.13.2/junit-4.13.2 8e495b634469d64fb8acfa3495a065cbacc8a0fff55ce1e31007be4c16dc57d3
jar hamcrest-core-1.3 org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3 66fdef91e9739348df7a096aa384a5685f4e875584cce89386a7a47251c4d8e9
.tools/uv/bin/uv pip install --python .venv/bin/python --target "$dir/crypto" 'cryptography==51.0.1'
export PYTHONPATH="$dir/crypto:infra/k8s/scripts:src"
export PYSPARK_SUBMIT_ARGS="--driver-class-path $dir/cluster.jar:$dir/junit-4.13.2.jar:$dir/hamcrest-core-1.3.jar pyspark-shell"
.venv/bin/python -m infra.lakehouse.replica
