#!/usr/bin/env bash
# Create the kind cluster and install the Strimzi operator (watching the
# signalyard namespace).
set -euo pipefail
cd "$(dirname "$0")"
STRIMZI_VERSION=1.3.1

if ! kind get clusters | grep -qx signalyard; then
  kind create cluster --config kind-config.yaml --wait 120s
fi
kubectl config use-context kind-signalyard
kubectl get ns signalyard >/dev/null 2>&1 || kubectl create namespace signalyard

curl -fsSL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
  | sed 's/namespace: myproject/namespace: signalyard/' \
  | kubectl apply -n signalyard --server-side -f -
kubectl -n signalyard rollout status deploy/strimzi-cluster-operator --timeout=300s
