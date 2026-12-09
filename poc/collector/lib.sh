# shellcheck shell=bash disable=SC2034
# Shared helpers for start.sh, stop.sh, pause.sh, resume.sh and restart.sh.
# Source it; do not run it.
#
# An instance is named after its config file: collector/tee.yaml -> "tee".
# Pid file: run/collector/<name>.pid. Log file: run/collector/<name>.log.

COLLECTOR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
POC_DIR=$(dirname "$COLLECTOR_DIR")
RUN_DIR="$POC_DIR/run"
STATE_DIR="$RUN_DIR/collector"
OTELCOL_BIN="${OTELCOL_BIN:-$COLLECTOR_DIR/bin/otelcol-contrib}"

die() { echo "$(basename "$0"): $*" >&2; exit 1; }

# resolve_instance <config path | name> sets CONFIG, NAME, PID_FILE, LOG_FILE.
resolve_instance() {
	local arg="${1:-}"
	[ -n "$arg" ] || die "usage: $(basename "$0") <config.yaml | instance name>"
	if [ -f "$arg" ]; then
		CONFIG=$(cd "$(dirname "$arg")" && pwd)/$(basename "$arg")
	elif [ -f "$COLLECTOR_DIR/$arg.yaml" ]; then
		CONFIG="$COLLECTOR_DIR/$arg.yaml"
	elif [ -f "$COLLECTOR_DIR/$arg" ]; then
		CONFIG="$COLLECTOR_DIR/$arg"
	else
		die "no config found for '$arg'"
	fi
	NAME=$(basename "$CONFIG" .yaml)
	PID_FILE="$STATE_DIR/$NAME.pid"
	LOG_FILE="$STATE_DIR/$NAME.log"
}

# instance_pid prints the pid if the pid file points at our collector process
# for this config. It checks /proc so a reused pid is never signalled.
instance_pid() {
	[ -f "$PID_FILE" ] || return 1
	local pid
	pid=$(cat "$PID_FILE" 2>/dev/null) || return 1
	[ -n "$pid" ] && [ -r "/proc/$pid/cmdline" ] || return 1
	local cmd
	cmd=$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null) || return 1
	case "$cmd" in
	*otelcol-contrib*"--config=$CONFIG"*) echo "$pid" ;;
	*) return 1 ;;
	esac
}

# proc_state prints the one-letter state of a pid (R, S, T, Z, ...).
proc_state() {
	awk '/^State:/ {print $2}' "/proc/$1/status" 2>/dev/null
}

# unix_sockets_in_config prints the Unix socket paths listed as endpoints.
unix_sockets_in_config() {
	grep -E '^[[:space:]]*endpoint:[[:space:]]*unix://' "$CONFIG" |
		sed -E 's#^[[:space:]]*endpoint:[[:space:]]*unix://##; s#[[:space:]]*(\#.*)?$##'
}
