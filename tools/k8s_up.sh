#!/usr/bin/env bash
# Local cluster from scratch (Q28): kind cluster, images, Redis seeded from the host's db3, gateway.
# Images go in as platform-specific archives: `kind load docker-image` fails on multi-arch images
# from Docker's containerd store ("content digest not found"), and the node cannot pull through
# the host's proxy (127.0.0.1 inside the node is the node itself).
set -euo pipefail
cd "$(dirname "$0")/.."
KIND=${KIND:-$HOME/go/bin/kind}
CTX=kind-rri
TMP=$(mktemp -d)
GW_TAG=${GW_TAG:-dev}
MODELS_TAG=${MODELS_TAG:-baseh100-genBh100}

$KIND get clusters | grep -qx rri || $KIND create cluster --config infra/k8s/kind.yaml
(cd serving/gateway && docker build -q -t rri-gateway:$GW_TAG . && docker build -q --build-arg CMD=./cmd/rollout -t rri-rollout:dev . && docker build -q --build-arg CMD=./cmd/soak -t rri-soak:dev .)
docker build -q -f infra/k8s/models.Dockerfile --build-arg BASE=${MODELS_TAG%%-*} --build-arg GEN=${MODELS_TAG#*-} \
  -t rri-models:$MODELS_TAG data/models
for img in redis:7.4-alpine rri-gateway:$GW_TAG rri-models:$MODELS_TAG rri-rollout:dev rri-soak:dev; do
  docker save --platform linux/arm64 "$img" -o "$TMP/img.tar"
  $KIND load image-archive "$TMP/img.tar" --name rri
done
kubectl --context $CTX apply -f infra/k8s/redis.yaml
kubectl --context $CTX rollout status statefulset/redis --timeout=180s
[ "$(.venv/bin/python -c "import redis;print(redis.Redis(port=16379).dbsize())")" -gt 0 ] || .venv/bin/python tools/k8s_seed_redis.py
kubectl --context $CTX apply -f infra/k8s/gateway.yaml
kubectl --context $CTX set image deploy/gateway gateway=rri-gateway:$GW_TAG models=rri-models:$MODELS_TAG
kubectl --context $CTX rollout status deploy/gateway --timeout=180s
rm -rf "$TMP"
