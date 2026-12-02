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

pip install -q -r agents/requirements.txt

echo "Starting Fire Intelligence agents on port ${AGENTS_PORT}"
python -m agents.agent_loop
