#!/usr/bin/env bash
set -euo pipefail

# Helper script to build a RabbitMQ image with STOMP baked in and a Squid proxy,
# run them locally, wait for their ports to be ready, run the Rust smoke test
# and the live suite over WebSocket and through the proxy, and cleanup.

IMAGE_NAME="${IMAGE_NAME:-iridium-rabbitmq-stomp:local}"
CONTAINER_NAME="${CONTAINER_NAME:-iridium_rabbitmq_local}"
PROXY_IMAGE="${PROXY_IMAGE:-iridium-squid:local}"
PROXY_NAME="${PROXY_NAME:-iridium_squid_local}"
NETWORK_NAME="${NETWORK_NAME:-iridium_smoke_local}"
BUILD_CONTEXT=".github/docker/rabbitmq-stomp"
RABBIT_USER="${RABBIT_USER:-guest}"
RABBIT_PASS="${RABBIT_PASS:-guest}"

cleanup() {
  rm -rf "${LOGS:-}"
  echo "Cleaning up: removing containers, network and images..."
  docker rm -fv "${CONTAINER_NAME}" "${PROXY_NAME}" >/dev/null 2>&1 || true
  docker network rm "${NETWORK_NAME}" >/dev/null 2>&1 || true
  docker image rm "${IMAGE_NAME}" "${PROXY_IMAGE}" >/dev/null 2>&1 || true
}

trap cleanup EXIT

echo "Building RabbitMQ image with STOMP enabled: ${IMAGE_NAME}"
docker build -t "${IMAGE_NAME}" "${BUILD_CONTEXT}"
echo "Building Squid image: ${PROXY_IMAGE}"
docker build -t "${PROXY_IMAGE}" .github/docker/squid

docker network create "${NETWORK_NAME}" >/dev/null

echo "Starting RabbitMQ container: ${CONTAINER_NAME}"
docker run -d --name "${CONTAINER_NAME}" --network "${NETWORK_NAME}" \
  -e RABBITMQ_DEFAULT_USER="${RABBIT_USER}" \
  -e RABBITMQ_DEFAULT_PASS="${RABBIT_PASS}" \
  -p 5672:5672 -p 61613:61613 -p 15672:15672 -p 15674:15674 \
  "${IMAGE_NAME}"

# On loopback only: port 3129 lets anyone tunnel anywhere.
echo "Starting Squid container: ${PROXY_NAME}"
docker run -d --name "${PROXY_NAME}" --network "${NETWORK_NAME}" \
  -p 127.0.0.1:3128:3128 -p 127.0.0.1:3129:3129 "${PROXY_IMAGE}"

echo "Waiting for RabbitMQ management API to be ready..."
for i in $(seq 1 60); do
  if curl -sf -u "${RABBIT_USER}:${RABBIT_PASS}" http://localhost:15672/api/overview >/dev/null 2>&1; then
    echo "✓ Management API is responding (attempt $i)"
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "ERROR: Management API never became available. Dumping container logs:"
    docker logs "${CONTAINER_NAME}" || true
    exit 2
  fi
  sleep 2
done

# Both plugins are baked into the image, so their ports are what is left to
# wait for.
for port in 61613 15674 3128 3129; do
  echo "Verifying port ${port} accepts connections..."
  for i in $(seq 1 30); do
    if (echo > "/dev/tcp/localhost/${port}") >/dev/null 2>&1; then
      break
    fi
    if [ "$i" -eq 30 ]; then
      echo "ERROR: port ${port} never accepted connections. Dumping container logs:"
      docker logs "${CONTAINER_NAME}" || true
      docker logs "${PROXY_NAME}" || true
      exit 2
    fi
    sleep 1
  done
done

echo "✓ RabbitMQ and Squid are ready"
echo ""

export STOMP_LIVE_LOGIN="${RABBIT_USER}" STOMP_LIVE_PASSCODE="${RABBIT_PASS}"
cargo test --features ws --test live_broker --test stomp_smoke --no-run

# The live suite is mostly waiting, so its runs go side by side. Each names its
# queues after its process, and they do not meet.
LOGS=$(mktemp -d)
live() {
  cargo test --features ws --test live_broker -- --test-threads=1 >"${LOGS}/$1" 2>&1
}

test_exit=0
echo "Running Rust smoke test..."
RUN_STOMP_SMOKE=1 cargo test --features ws --test stomp_smoke -- --nocapture || test_exit=$?

echo "Running the live suite over WebSocket and through the proxy..."
STOMP_LIVE_ADDR=ws://localhost:15674/ws live websocket &
websocket=$!
# Only the proxy can resolve the container's name.
STOMP_LIVE_ADDR="${CONTAINER_NAME}:61613" \
  STOMP_LIVE_PROXY=http://localhost:3129 live proxy &
proxy=$!
STOMP_LIVE_ADDR="ws://${CONTAINER_NAME}:15674/ws" \
  STOMP_LIVE_PROXY=http://localhost:3128 \
  STOMP_LIVE_PROXY_USER=proxyuser:proxypass live websocket-proxy-password &
websocket_proxy=$!
for pid in "$websocket" "$proxy" "$websocket_proxy"; do
  wait "$pid" || test_exit=$?
done
tail -n +1 "${LOGS}"/*

if [ "$test_exit" -ne 0 ]; then
  echo "Tests failed with exit code ${test_exit}; showing the logs for debugging:"
  docker logs "${CONTAINER_NAME}" || true
  docker logs "${PROXY_NAME}" || true
fi

exit "$test_exit"
