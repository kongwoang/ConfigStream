#!/usr/bin/env bash
# Local-only telemetry for the Mac demo. No system service or Docker daemon required.
set -euo pipefail
dir="$PWD/.cache/lab-monitor"
mkdir -p "$dir"/{provisioning/{dashboards,datasources,plugins,alerting},data} .tools/monitor
install_tool() {
    local name=$1 digest=$2 file="$dir/$1.tar.gz"
    [[ -x .tools/monitor/$name/$3/bin/$name ]] && return
    [[ $(uname -sm) == 'Darwin arm64' ]] || { echo 'Set PROMETHEUS_BIN, GRAFANA_BIN and GRAFANA_HOME'; exit 1; }
    if [[ ! -f "$file" ]]; then
        curl -fLsS --retry 3 -H 'Authorization: Bearer QQ==' \
          "https://ghcr.io/v2/homebrew/core/$name/blobs/sha256:$digest" -o "$file.part"
        mv "$file.part" "$file"
    fi
    echo "$digest  $file" | shasum -a 256 -c -
    tar -xzf "$file" -C .tools/monitor
}
if [[ -z "${PROMETHEUS_BIN:-}" ]]; then
    install_tool prometheus 3e6176204d7625af7713005f236d2cb9147c159b2ee3946caef80daa309febc4 3.17.0
    PROMETHEUS_BIN=.tools/monitor/prometheus/3.17.0/bin/prometheus
fi
if [[ -z "${GRAFANA_BIN:-}" ]]; then
    install_tool grafana 847c6b050b65cd841ef6401a3f2ee4e9fc0aa44a34a1c29500a09dbc4893c2f2 13.4.0
    if [[ ! -e "$dir/plugins/prometheus/plugin.json" ]]; then
        if [[ ! -f "$dir/plugin.zip" ]]; then
            curl -fsSL --retry 3 'https://grafana.com/api/plugins/prometheus/versions/13.3.2/download?os=darwin&arch=arm64' -o "$dir/plugin.zip.part"
            mv "$dir/plugin.zip.part" "$dir/plugin.zip"
        fi
        echo "91212c35e08d2e9c23345b40edf1b1b36a6c14148ea596a5166c20282b2f0b91  $dir/plugin.zip" | shasum -a 256 -c -
        unzip -oq "$dir/plugin.zip" -d "$dir/plugins"
    fi
    export GF_PATHS_PLUGINS="$dir/plugins"
    GRAFANA_BIN=.tools/monitor/grafana/13.4.0/bin/grafana
    GRAFANA_HOME="$PWD/.tools/monitor/grafana/13.4.0/share/grafana"
fi
cat > "$dir/provisioning/datasources/prom.yml" <<'YML'
apiVersion: 1
datasources:
  - name: ConfigStream
    uid: cs-prom
    type: prometheus
    access: proxy
    url: http://127.0.0.1:19090
    isDefault: true
    jsonData:
      timeInterval: 5s
YML
cat > "$dir/provisioning/dashboards/configstream.yml" <<YML
apiVersion: 1
providers:
  - name: Demo
    type: file
    options:
      path: "$PWD/infra/monitor"
YML
"$PROMETHEUS_BIN" --config.file=infra/monitor/prometheus.yml --storage.tsdb.path="$dir/prom" \
    --web.listen-address=127.0.0.1:19090 > "$dir/prom.log" 2>&1 &
prom=$!
trap 'kill "$prom" 2>/dev/null || true' EXIT
export GF_SERVER_HTTP_ADDR=127.0.0.1 GF_SERVER_HTTP_PORT=13001
export GF_PATHS_DATA="$dir/data" GF_PATHS_PROVISIONING="$dir/provisioning"
export GF_ANALYTICS_REPORTING_ENABLED=false GF_ANALYTICS_CHECK_FOR_UPDATES=false
export GF_PLUGINS_PREINSTALL_DISABLED=true GF_AUTH_ANONYMOUS_ENABLED=true
export GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer GF_AUTH_DISABLE_LOGIN_FORM=true
export GF_SECURITY_ADMIN_PASSWORD="$(openssl rand -hex 24)"
echo 'Grafana http://127.0.0.1:13001/d/configstream'
"$GRAFANA_BIN" server --homepath "$GRAFANA_HOME" > "$dir/grafana.log" 2>&1
