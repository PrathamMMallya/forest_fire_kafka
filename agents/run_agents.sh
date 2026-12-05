#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -f agents/.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source agents/.env
  set +a
fi

export PYTHONPATH="${ROOT}:${PYTHONPATH:-}"
export AGENTS_PORT="${AGENTS_PORT:-6942}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
export ES_URL="${ES_URL:-http://localhost:9200}"

PYTHON="${PYTHON:-${ROOT}/.venv/bin/python}"
if [[ ! -x "$PYTHON" ]]; then
  PYTHON="$(command -v python3 || command -v python)"
fi

if ! "$PYTHON" -c 'import cohere, confluent_kafka, flask, flask_cors, h3, requests' >/dev/null 2>&1; then
  "$PYTHON" -m pip install -q -r agents/requirements.txt
fi

echo "Starting Fire Intelligence agents on port ${AGENTS_PORT}"
"$PYTHON" -m agents.agent_loop
