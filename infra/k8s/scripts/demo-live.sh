#!/usr/bin/env bash
# Run from the repository root on the prepared teaching Mac.
set -euo pipefail
export PATH="$PWD/.tools/lima/bin:$PWD/.tools/k8s:$PATH"
export LIMA_HOME="$HOME/.configstream-k8s-lima"
export KUBECONFIG="$PWD/.cache/phase20-k8s/kubeconfig"
vm=configstream-k8s

case "$(limactl list "$vm" --format '{{.Status}}')" in
    Stopped) limactl start --tty=false "$vm" ;;
    Running) ;;
    *) echo "Check the dedicated VM in infra/k8s/README.md" >&2; exit 1 ;;
esac
for attempt in {1..60}; do
    if kubectl --request-timeout=3s get node "$vm" >/dev/null 2>&1; then break; fi
    sleep 2
done
kubectl wait node/"$vm" --for=condition=Ready --timeout=90s
kubectl wait -n cs-infra pod/minio-0 pod/configstream-single-0 --for=condition=Ready --timeout=240s
# Lima may restore stale Ready conditions before the API listens again.
echo "Waiting for FastAPI and Elasticsearch on K3s..."
deadline=$((SECONDS + 240))
until kubectl --request-timeout=4s get --raw /api/v1/namespaces/cs-app/services/api:8000/proxy/readyz >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
        kubectl get pods -n cs-app >&2
        echo "API readiness timed out" >&2
        exit 1
    fi
    sleep 2
done
kubectl port-forward -n cs-app svc/api 18800:8000 --address 127.0.0.1 > .cache/demo-forward.log 2>&1 &
forward=$!
trap 'kill "$forward" 2>/dev/null || true' EXIT
for attempt in {1..50}; do
    kill -0 "$forward" || { cat .cache/demo-forward.log >&2; exit 1; }
    if grep -q 'Forwarding from' .cache/demo-forward.log; then break; fi
    sleep 0.1
done
curl -fsS --retry 8 --retry-all-errors --retry-delay 2 --max-time 4 http://127.0.0.1:18800/readyz
kill -0 "$forward"
echo
echo "Open http://127.0.0.1:13000/operations/ and start a pipeline with the local Airflow scheduler."
cd frontend
node tests/serve.mjs --live
