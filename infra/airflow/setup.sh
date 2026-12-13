#!/usr/bin/env bash
# Run at the project root after make spark-setup. Nothing is installed globally.
set -euo pipefail
uv=.tools/uv/bin/uv
mkdir -p .cache/{airflow,trino}

download() {
    local path=$1 digest=$2 url=$3
    if [[ ! -f "$path" ]]; then
        curl -fsSL --retry 3 -C - "$url" -o "$path.part"
        echo "$digest  $path.part" | shasum -a 256 -c -
        mv "$path.part" "$path"
    else
        echo "$digest  $path" | shasum -a 256 -c -
    fi
}

download .cache/airflow/constraints.txt 4b1a6a293768efc03620838398df4472eca38abdb3460aea53911111af20675f \
    https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
if [[ ! -x .tools/airflow/bin/python ]]; then
    "$uv" venv --python .venv/bin/python .tools/airflow
fi
"$uv" pip install --python .tools/airflow/bin/python --constraint .cache/airflow/constraints.txt apache-airflow==2.10.5

if [[ -z "${TRINO_JAVA_HOME:-}" ]]; then
    if [[ $(uname -sm) != "Darwin arm64" ]]; then
        echo "Set TRINO_JAVA_HOME to a Java 25 installation. Keep JAVA_HOME on 21 for Spark." >&2
        exit 1
    fi
    download .cache/trino/java25.tar.gz 70adbb3ce5cf924c8b60dd84272fdd5fba6d021014aa0c1f5cf66a198bd270c5 \
        https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/OpenJDK25U-jre_aarch64_mac_hotspot_25.0.5.1_2.tar.gz
    mkdir -p .tools/java25
    tar -xzf .cache/trino/java25.tar.gz --strip-components=1 -C .tools/java25
fi

download .cache/trino/trino-server-483.tar.gz 4f3978428f26f36398c94b85a3e03b5301394919c8a4271b497b0fcd1698d0cb \
    https://github.com/trinodb/trino/releases/download/483/trino-server-483.tar.gz
tar -xzf .cache/trino/trino-server-483.tar.gz -C .cache/trino
