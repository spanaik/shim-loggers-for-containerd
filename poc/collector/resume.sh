#!/usr/bin/env bash
# resume.sh <config.yaml | name> - SIGCONT a paused instance.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
resolve_instance "${1:-}"
pid=$(instance_pid) || die "$NAME not running"
kill -CONT "$pid"
echo "=== resume $(date -u +%FT%T.%3NZ)" >>"$LOG_FILE"
echo "$NAME resumed (pid $pid, state $(proc_state "$pid"))"
