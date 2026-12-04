#!/bin/bash
set -uo pipefail

# Прямой запуск из venv, собранного в образе, — быстрее, чем `uv run`
# (не тратит время на повторную компиляцию байткода при каждом старте).
if [ -x /app/.venv/bin/python ]; then
  PYTHON=(/app/.venv/bin/python)
else
  PYTHON=(uv run python)
fi

pids=()

stop() {
  rc=$?
  trap - EXIT INT TERM
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  exit "$rc"
}
trap stop EXIT INT TERM

# 1. Миграции до запуска API.
attempt=1
until "${PYTHON[@]}" -m alembic upgrade head; do
  echo "[run.sh] migrations failed (attempt $attempt), retrying in 2s" >&2
  attempt=$((attempt + 1))
  sleep 2
done
echo "[run.sh] migrations applied" >&2

# 2. API и consumer; падение любого процесса завершает контейнер.
"${PYTHON[@]}" -m bin.api &
pids+=($!)
"${PYTHON[@]}" -m bin.consumer &
pids+=($!)

wait -n "${pids[@]}"
