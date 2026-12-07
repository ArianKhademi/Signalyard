#!/usr/bin/env bash
# Build the Signalyard image, load it into kind, apply the manifests and wait
# for everything to be ready.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
kubectl config use-context kind-signalyard >/dev/null

docker build -t signalyard:dev .
kind load docker-image signalyard:dev --name signalyard

kubectl kustomize --load-restrictor=LoadRestrictionsNone deploy/k8s | kubectl apply --server-side --force-conflicts -f -

echo "waiting for Kafka (Strimzi)..."
kubectl -n signalyard wait kafka/signalyard --for=condition=Ready --timeout=600s
kubectl -n signalyard wait kafkatopic --all --for=condition=Ready --timeout=300s
for d in otelcol toxiproxy grafana queryapi consumer-logs consumer-traces consumer-metrics; do
  kubectl -n signalyard rollout status deploy/$d --timeout=300s
done
for s in opensearch prometheus; do
  kubectl -n signalyard rollout status statefulset/$s --timeout=300s
done
# Config maps keep fixed names, so restart to pick up config changes.
kubectl -n signalyard rollout restart deploy/otelcol deploy/grafana >/dev/null
kubectl -n signalyard rollout status deploy/otelcol --timeout=120s
kubectl -n signalyard get pods -o wide
cat <<MSG

OTLP gRPC   localhost:24317
OpenSearch  http://localhost:29200
Prometheus  http://localhost:29090
Grafana     http://localhost:23000
Query API   http://localhost:28080
MSG
