#!/usr/bin/env bash
# Gate 0 acceptance check (see PLAN.md). Run after `docker compose up -d`.
# Exits non-zero if any check fails, printing which one.

set -uo pipefail
cd "$(dirname "$0")/.."

# On Git Bash / MSYS (Windows), absolute-looking args like `/` get silently
# rewritten to a Windows path before reaching `docker exec` -- this disables
# that path conversion for this script.
export MSYS_NO_PATHCONV=1

fail=0
check() {
  local name="$1"; shift
  if "$@" >/tmp/gate0_check_out 2>&1; then
    echo "[PASS] $name"
  else
    echo "[FAIL] $name"
    sed 's/^/       /' /tmp/gate0_check_out
    fail=1
  fi
}

echo "--- Gate 0: infra up ---"

check "containers running, no restart loops" bash -c '
  docker compose ps --format "{{.Name}} {{.State}}" | grep -v "running" | grep -q . && exit 1 || exit 0
'

check "kafka round-trip (produce+consume a test message)" bash -c '
  TOPIC="gate0-test-$(date +%s)"
  MSG="gate0-$(date +%s)"
  docker exec -i kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
  echo "$MSG" | docker exec -i kafka kafka-console-producer --bootstrap-server localhost:9092 --topic "$TOPIC" >/dev/null
  OUT=$(timeout 10 docker exec -i kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning --max-messages 1 2>/dev/null)
  docker exec -i kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic "$TOPIC" >/dev/null 2>&1
  [ "$OUT" = "$MSG" ]
'

check "redis ping" bash -c 'docker exec redis redis-cli ping | grep -q PONG'

check "hdfs ls /" bash -c 'docker exec namenode hdfs dfs -ls /'

check "spark master UI reachable" bash -c 'curl -sf http://localhost:8080 >/dev/null'

echo "--- done ---"
exit $fail
