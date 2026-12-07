#!/usr/bin/env bash
# Run the full stack locally without Docker (used for development/self-test).
# Starts csi-sim (:8081), k8s-sim (:8080), web (:8000) with logs under .run/.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p .run

export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export CSI_PORT="${CSI_PORT:-8081}"
export K8S_PORT="${K8S_PORT:-8080}"
export WEB_PORT="${WEB_PORT:-8000}"
export CSI_SIM_URL="${CSI_SIM_URL:-http://127.0.0.1:${CSI_PORT}}"
export K8S_SIM_URL="${K8S_SIM_URL:-http://127.0.0.1:${K8S_PORT}}"
export CSI_QUERY_TIMEOUT="${CSI_QUERY_TIMEOUT:-2.5}"
export INSPECT_WINDOW_S="${INSPECT_WINDOW_S:-1.8}"
export RACE_DELAY_S="${RACE_DELAY_S:-0.9}"

PY="${PYTHON:-python3}"

echo "[run-local] starting csi-sim on :${CSI_PORT} -> .run/csi.log"
"$PY" -m sim.csi_sim > .run/csi.log 2>&1 &
CSI_PID=$!
echo "[run-local] starting k8s-sim on :${K8S_PORT} -> .run/k8s.log"
CSI_SIM_URL="${CSI_SIM_URL}" "$PY" -m sim.k8s_sim > .run/k8s.log 2>&1 &
K8S_PID=$!
sleep 1
echo "[run-local] starting web on :${WEB_PORT} -> .run/web.log"
K8S_SIM_URL="${K8S_SIM_URL}" CSI_SIM_URL="${CSI_SIM_URL}" \
  CSI_QUERY_TIMEOUT="${CSI_QUERY_TIMEOUT}" INSPECT_WINDOW_S="${INSPECT_WINDOW_S}" \
  RACE_DELAY_S="${RACE_DELAY_S}" \
  "$PY" -m app.main > .run/web.log 2>&1 &
WEB_PID=$!

cleanup() {
  echo "[run-local] stopping services (pids $WEB_PID $K8S_PID $CSI_PID)"
  kill "$WEB_PID" "$K8S_PID" "$CSI_PID" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

echo "[run-local] waiting for health..."
for i in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:${WEB_PORT}/healthz" >/dev/null 2>&1; then
    echo "[run-local] ready: open http://localhost:${WEB_PORT}"
    break
  fi
  sleep 0.5
done

wait "$WEB_PID"
