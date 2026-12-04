#!/usr/bin/env bash
# Cron wrapper for the Spark batch job (gw VM). See subway-batch.cron.
# - skips the run if the previous batch is still going (flock)
# - keeps the full log of the last run only, plus one summary line per run
set -uo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOG_DIR="${LOG_DIR:-$HOME/subway-spark}"
mkdir -p "$LOG_DIR"

exec 9>/tmp/subway-batch.lock
if ! flock -n 9; then
  echo "$(date -Is) skip: previous batch still running" >> "$LOG_DIR/batch-cron.log"
  exit 0
fi

"$REPO_DIR/deploy/cluster/spark-submit.sh" batch > "$LOG_DIR/batch-last.log" 2>&1
rc=$?
app=$(grep -oE 'application_[0-9]+_[0-9]+' "$LOG_DIR/batch-last.log" | head -1)
status=$(grep -oE 'final status: [A-Z]+' "$LOG_DIR/batch-last.log" | tail -1)
echo "$(date -Is) exit=$rc ${app:-no-app} ${status:-final status: unknown}" >> "$LOG_DIR/batch-cron.log"
exit "$rc"
