#!/usr/bin/env bash
# stop.sh <config.yaml | name> - stop one collector instance (SIGTERM, then SIGKILL after 10 s).
# A paused (SIGSTOP) instance gets SIGCONT after SIGTERM so it can shut down.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
resolve_instance "${1:-}"

if ! pid=$(instance_pid); then
	rm -f "$PID_FILE"
	echo "$NAME not running"
	exit 0
fi
echo "=== stop $(date -u +%FT%T.%3NZ)" >>"$LOG_FILE"
kill -TERM "$pid"
kill -CONT "$pid" 2>/dev/null || true
for _ in $(seq 1 100); do
	kill -0 "$pid" 2>/dev/null || { rm -f "$PID_FILE"; echo "$NAME stopped (pid $pid)"; exit 0; }
	sleep 0.1
done
kill -KILL "$pid" 2>/dev/null || true
rm -f "$PID_FILE"
echo "$NAME killed after 10 s (pid $pid)"
