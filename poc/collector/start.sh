#!/usr/bin/env bash
# start.sh <config.yaml | name> - start one collector instance in the background.
# Waits until the collector logs "Everything is ready" (or fails after 20 s).
set -euo pipefail
umask 077
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
resolve_instance "${1:-}"

mkdir -p "$STATE_DIR" "$RUN_DIR/out"
[ -x "$OTELCOL_BIN" ] || die "collector binary not found: $OTELCOL_BIN"

if pid=$(instance_pid); then
	die "$NAME already running (pid $pid)"
fi
rm -f "$PID_FILE"

# A collector that was killed (SIGKILL) leaves its Unix socket behind and the
# next bind fails. No instance runs for this config, so remove stale sockets.
while IFS= read -r sock; do
	[ -n "$sock" ] || continue
	if [ -S "$sock" ]; then
		rm -f "$sock"
	elif [ -e "$sock" ]; then
		die "$sock exists and is not a socket"
	fi
done < <(unix_sockets_in_config)

start_offset=0
[ -f "$LOG_FILE" ] && start_offset=$(stat -c %s "$LOG_FILE")
echo "=== start $(date -u +%FT%T.%3NZ) config=$CONFIG" >>"$LOG_FILE"

# setsid: own session, so a Ctrl-C in the caller's terminal does not reach it.
setsid "$OTELCOL_BIN" "--config=$CONFIG" </dev/null >>"$LOG_FILE" 2>&1 &
pid=$!
echo "$pid" >"$PID_FILE"

for _ in $(seq 1 200); do
	if ! kill -0 "$pid" 2>/dev/null; then
		tail -n 30 "$LOG_FILE" >&2
		rm -f "$PID_FILE"
		die "$NAME exited during start, see $LOG_FILE"
	fi
	if tail -c +"$((start_offset + 1))" "$LOG_FILE" | grep -q 'Everything is ready'; then
		echo "$NAME started (pid $pid, log $LOG_FILE)"
		exit 0
	fi
	sleep 0.1
done
die "$NAME did not report ready within 20 s, see $LOG_FILE"
