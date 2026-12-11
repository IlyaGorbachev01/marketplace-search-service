#!/bin/bash
set -uo pipefail

# Сколько секунд ждать корректного завершения дочерних процессов,
# прежде чем добить их SIGKILL. Должно быть меньше terminationGracePeriod
# в Kubernetes (по умолчанию 30 с).
GRACE_SECONDS="${GRACE_SECONDS:-25}"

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
  # SIGTERM/SIGINT — штатная остановка (деплой, spot eviction), не ошибка.
  if [ "$rc" -eq 130 ] || [ "$rc" -eq 143 ]; then
    rc=0
  fi
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  deadline=$((SECONDS + GRACE_SECONDS))
  while [ "$SECONDS" -lt "$deadline" ]; do
    alive=0
    for pid in "${pids[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        alive=1
      fi
    done
    if [ "$alive" -eq 0 ]; then
      break
    fi
    sleep 1
  done
  for pid in "${pids[@]}"; do
    kill -KILL "$pid" 2>/dev/null || true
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
