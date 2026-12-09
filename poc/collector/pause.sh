#!/usr/bin/env bash
# pause.sh <config.yaml | name> - SIGSTOP the instance to simulate a hung agent.
# Its sockets stay open: the kernel still accepts connections and buffers data
# until the socket buffers are full, but nothing is read.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
resolve_instance "${1:-}"
pid=$(instance_pid) || die "$NAME not running"
kill -STOP "$pid"
echo "=== pause $(date -u +%FT%T.%3NZ)" >>"$LOG_FILE"
echo "$NAME paused (pid $pid, state $(proc_state "$pid"))"
