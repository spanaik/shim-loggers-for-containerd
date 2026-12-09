#!/usr/bin/env bash
# scenarios.sh <shim binary> <T0..T8 | all | cleanup> ...
#
# Runs the tee PoC scenarios. Run it as your normal user, NOT with sudo: the
# collectors and check.py run as you, and only the runner is started with
# "sudo -n" (the containerd socket is root-only). The script calls "sudo -v" once
# at the start and refreshes it in the background so no password prompt lands in
# the middle of a timed run.
#
# Outputs:
#   run/out/<T>/<case>/       main.log (json-file), collector files, stats files, runner.log
#   harness/results/<T>/      <case>.runner.json, <case>.check.json, <case>.tee-stats.json, ...
#   harness/results/<T>.json  everything of one scenario (harness/combine.py)
#
# Environment:
#   SHIM_AS_USER=1    pass --uid/--gid of the caller to the shim, so the files it writes
#                     (json-file, stats) belong to you; 0 = shim stays root and the
#                     script runs "sudo chown" on the case folder afterwards
#   EXTRA_SHIM_ARGS   extra key=value shim args for every run, space separated
#                     (for example "mode=non-blocking max-buffer-size=4m")
#   BASE_SHIM         upstream shim for the T8 "upstream" case
#                     (default shim-base/bin/shim-loggers-for-containerd)
#   T8_REPEAT=1       runs per T8 case
#   T1_TCP=0          1 = T1 also runs a tee to Fluent Forward over TCP 127.0.0.1:24224
#   NAMESPACE=shimtee-poc
#   RESULTS_DIR       results folder (default harness/results)
#   RUNNER_CMD        test hook: run this instead of "sudo -n harness/bin/runner" and skip
#                     sudo, e.g. RUNNER_CMD=harness/test/mock-runner.sh (no containerd)
# No "set -u": bash 4.2 treats an empty "${a[@]}" as unbound.
set -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
POC=$(dirname "$HERE")
COL=$POC/collector
OUT=$POC/run/out
RES=${RESULTS_DIR:-$HERE/results}
RUNNER=$HERE/bin/runner
GEN=$HERE/bin/gen
NAMESPACE=${NAMESPACE:-shimtee-poc}
SHIM_AS_USER=${SHIM_AS_USER:-1}
BASE_SHIM=${BASE_SHIM:-$POC/shim-base/bin/shim-loggers-for-containerd}
T8_REPEAT=${T8_REPEAT:-1}
T1_TCP=${T1_TCP:-0}
if [ -n "${RUNNER_CMD:-}" ]; then
	read -r -a RUN_CMD <<<"$RUNNER_CMD"
	NEED_SUDO=0
else
	RUN_CMD=(sudo -n "$RUNNER")
	NEED_SUDO=1
fi

FF_SOCK=$POC/run/ff.sock
FF_SOCK_ADDR=unix://$FF_SOCK
FF_TCP_ADDR=tcp://127.0.0.1:24224
MAIN_FF_ADDR=tcp://127.0.0.1:24225
OTLP_EP=http://127.0.0.1:4318/v1/logs

# ECS-style labels for T6/T7. 111122223333 is the AWS documentation example account.
LABELS_JSON='{"com.amazonaws.ecs.cluster":"poc-cluster","com.amazonaws.ecs.task-arn":"arn:aws:ecs:us-west-2:111122223333:task/poc-cluster/0123456789abcdef0123456789abcdef","com.amazonaws.ecs.task-definition-family":"poc-family","com.amazonaws.ecs.task-definition-version":"7","com.amazonaws.ecs.container-name":"app","poc.custom":"hello world & more"}'
LABEL_KEYS='com.amazonaws.ecs.cluster,com.amazonaws.ecs.task-arn,com.amazonaws.ecs.task-definition-family,com.amazonaws.ecs.task-definition-version,com.amazonaws.ecs.container-name,poc.custom'

log() { printf '[%s] %s\n' "$(date +%T)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }
py() { python3 -I "$@"; }

# ---------------------------------------------------------------- preflight / sudo

SUDO_KEEPALIVE_PID=
preflight() {
	[ "$(id -u)" -ne 0 ] || die "run as your normal user; the script calls sudo only for the runner"
	[ -x "$RUNNER" ] && [ -x "$GEN" ] || die "build harness/bin/runner and harness/bin/gen first (see README)"
	[ -x "$COL/bin/otelcol-contrib" ] || die "collector binary missing: $COL/bin/otelcol-contrib"
	mkdir -p "$OUT" "$RES"
	if [ "$NEED_SUDO" = 1 ]; then
		log "sudo -v (the runner needs root for the containerd socket)"
		sudo -v || die "sudo failed"
		(while sleep 50; do sudo -n -v 2>/dev/null || exit; done) &
		SUDO_KEEPALIVE_PID=$!
	else
		log "RUNNER_CMD set: using ${RUN_CMD[*]}, no sudo"
	fi
	trap 'kill $SUDO_KEEPALIVE_PID 2>/dev/null; "$COL/stop.sh" tee >/dev/null 2>&1; "$COL/stop.sh" main-fluentd >/dev/null 2>&1' EXIT
}

# ---------------------------------------------------------------- collectors

# Output files of each collector instance (see collector/*.yaml).
col_files() {
	case $1 in
	tee) echo "otlp.jsonl ff-sock.jsonl ff-tcp.jsonl" ;;
	main-fluentd) echo "main-ff.jsonl" ;;
	esac
}

# col_fresh <name>: stop, delete the old output files, start.
col_fresh() {
	"$COL/stop.sh" "$1" >/dev/null
	for f in $(col_files "$1"); do rm -f "$OUT/$f"; done
	"$COL/start.sh" "$1" >/dev/null || die "collector $1 did not start"
}

# col_collect <name> <dir>: stop (flushes the file exporter) and move its files to <dir>.
col_collect() {
	"$COL/stop.sh" "$1" >/dev/null
	for f in $(col_files "$1"); do
		[ -f "$OUT/$f" ] && mv "$OUT/$f" "$2/$f"
	done
	return 0
}

col_stop_all() {
	"$COL/stop.sh" tee >/dev/null
	"$COL/stop.sh" main-fluentd >/dev/null
}

# ---------------------------------------------------------------- runner

# Shim args shared by all runs.
common_args() {
	local a=()
	if [ "$SHIM_AS_USER" = 1 ]; then
		a+=(--shim-arg "uid=$(id -u)" --shim-arg "gid=$(id -g)")
	fi
	local kv
	for kv in ${EXTRA_SHIM_ARGS:-}; do a+=(--shim-arg "$kv"); done
	[ ${#a[@]} -eq 0 ] || printf '%s\n' "${a[@]}"
}

# Arguments for the main json-file driver writing to <dir>/main.log.
main_jsonfile() { printf '%s\n' --shim-arg log-driver=json-file --shim-arg "log-path=$1/main.log"; }

# Tee flags (Agent A's names).
tee_ff() { # <dir> [address]
	printf '%s\n' --shim-arg tee-log-driver=fluentd --shim-arg "tee-fluentd-address=${2:-$FF_SOCK_ADDR}" \
		--shim-arg "tee-fluentd-async=${TEE_FF_ASYNC:-true}" --shim-arg tee-max-buffer-size=1m \
		--shim-arg "tee-stats-file=$1/tee-stats.json"
}
tee_otlp() { # <dir>
	printf '%s\n' --shim-arg tee-log-driver=otlp --shim-arg "tee-otlp-endpoint=$OTLP_EP" \
		--shim-arg tee-max-buffer-size=1m --shim-arg "tee-stats-file=$1/tee-stats.json"
}
main_otlp() { # <dir>
	printf '%s\n' --shim-arg log-driver=otlp --shim-arg "otlp-endpoint=$OTLP_EP" \
		--shim-arg "otlp-stats-file=$1/otlp-stats.json"
}

RUN_PID=
# run_start <T> <case> <shim> <gen args> [runner args...]: starts the runner in the
# background (sets RUN_PID, CASE_DIR, CASE_RES). Wait with run_wait.
run_start() {
	local t=$1 c=$2 shim=$3 gen_args=$4
	shift 4
	CASE_DIR=$OUT/$t/$c
	CASE_RES=$RES/$t
	rm -rf "$CASE_DIR"
	mkdir -p "$CASE_DIR" "$CASE_RES"
	rm -f "$CASE_RES/$c".*.json
	local id common
	id="$t-$c-$(date +%s%N | cut -c 11-16)"
	mapfile -t common < <(common_args)
	log "$t/$c: start ($id)"
	"${RUN_CMD[@]}" --namespace "$NAMESPACE" --shim "$shim" --gen "$GEN" --gen-args "$gen_args" \
		--id "$id" --name "$t-$c" --started-file "$CASE_DIR/started" \
		"${common[@]}" "$@" >"$CASE_RES/$c.runner.json" 2>"$CASE_DIR/runner.log" &
	RUN_PID=$!
}

run_wait() {
	local rc=0
	wait "$RUN_PID" || rc=$?
	if [ "$SHIM_AS_USER" != 1 ] && [ "$NEED_SUDO" = 1 ]; then
		sudo -n chown -R "$(id -u):$(id -g)" "$CASE_DIR"
	fi
	log "$(basename "$CASE_DIR"): runner exit $rc: $(tail -n 1 "$CASE_RES/$(basename "$CASE_DIR").runner.json" 2>/dev/null | cut -c1-240)"
	for s in tee-stats otlp-stats; do
		[ -f "$CASE_DIR/$s.json" ] && cp "$CASE_DIR/$s.json" "$CASE_RES/$(basename "$CASE_DIR").$s.json"
	done
	return 0
}

run_case() { run_start "$@"; run_wait; }

# wait_started [timeout s]: until the runner wrote the started file.
wait_started() {
	local n=$((${1:-300} * 20))
	while [ $n -gt 0 ]; do
		[ -e "$CASE_DIR/started" ] && return 0
		[ -d "/proc/$RUN_PID" ] || return 1 # RUN_PID is sudo (root): kill -0 fails with EPERM
		sleep 0.05
		n=$((n - 1))
	done
	return 1
}

# check <T> <case> <gen args> <source specs...>: runs check.py with the expected set
# taken from the gen args.
check() {
	local t=$1 c=$2 gen_args=$3
	shift 3
	local lines size every
	lines=$(sed -nE 's/.*--lines[ =]([0-9]+).*/\1/p' <<<"$gen_args")
	size=$(sed -nE 's/.*--size[ =]([0-9]+).*/\1/p' <<<"$gen_args")
	every=$(sed -nE 's/.*--stderr-every[ =]([0-9]+).*/\1/p' <<<"$gen_args")
	local srcs=() s
	for s in "$@"; do srcs+=(--source "$s"); done
	py "$HERE/check.py" --expect-lines "${lines:-1000}" --expect-size "${size:-100}" \
		--expect-stderr-every "${every:-0}" --allow-missing-file "${srcs[@]}" \
		>"$RES/$t/$c.check.json" 2>"$OUT/$t/$c/check.err" ||
		log "$t/$c: check.py failed, see $OUT/$t/$c/check.err"
	py -c 'import json,sys; d=json.load(open(sys.argv[1])); [print("    %s: %s" % kv) for kv in d["summary"].items()]' \
		"$RES/$t/$c.check.json" >&2 2>/dev/null || true
}

combine() {
	local t=$1 shim=$2
	local head="" sha
	head=$(git -C "$(dirname "$shim")" rev-parse --short HEAD 2>/dev/null || true)
	sha=$(sha256sum "$shim" | cut -c1-16)
	py "$HERE/combine.py" "$RES" "$t" "shim=$shim" "shim_sha256_16=$sha" "git_head=$head" \
		"date=$(date -u +%FT%TZ)" "namespace=$NAMESPACE" "shim_as_user=$SHIM_AS_USER" \
		"extra_shim_args=${EXTRA_SHIM_ARGS:-}"
	log "$t: wrote $RES/$t.json"
}

lines_of() { mapfile -t "$1" < <("${@:2}"); }

# ---------------------------------------------------------------- scenarios

# T0: smoke test of the runner: 1000 lines, json-file main, no tee.
T0() {
	local shim=$1 g="--lines 1000 --size 100 --stderr-every 10" a
	lines_of a main_jsonfile "$OUT/T0/notee"
	run_case T0 notee "$shim" "$g" "${a[@]}"
	check T0 notee "$g" "main=jsonfile:$OUT/T0/notee/main.log"
	combine T0 "$shim"
}

# T1: 100,000 lines of 100 B; main json-file; tee to Fluent Forward (Unix socket),
# then tee to OTLP. Expect: every line, in order, same hash in main and tee.
T1() {
	local shim=$1 g="--lines 100000 --size 100 --stderr-every 10" m t
	local d=$OUT/T1/tee-ff
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d"
	run_case T1 tee-ff "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T1 tee-ff "$g" "main=jsonfile:$d/main.log" "tee-ff=otlp:$d/ff-sock.jsonl"

	d=$OUT/T1/tee-ff-sync
	col_fresh tee
	lines_of m main_jsonfile "$d"; TEE_FF_ASYNC=false lines_of t tee_ff "$d"
	run_case T1 tee-ff-sync "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T1 tee-ff-sync "$g" "main=jsonfile:$d/main.log" "tee-ff-sync=otlp:$d/ff-sock.jsonl"

	d=$OUT/T1/tee-otlp
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_otlp "$d"
	run_case T1 tee-otlp "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T1 tee-otlp "$g" "main=jsonfile:$d/main.log" "tee-otlp=otlp:$d/otlp.jsonl"

	if [ "$T1_TCP" = 1 ]; then
		d=$OUT/T1/tee-fftcp
		col_fresh tee
		lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d" "$FF_TCP_ADDR"
		run_case T1 tee-fftcp "$shim" "$g" "${m[@]}" "${t[@]}"
		col_collect tee "$d"
		check T1 tee-fftcp "$g" "main=jsonfile:$d/main.log" "tee-fftcp=otlp:$d/ff-tcp.jsonl"
	fi
	combine T1 "$shim"
}

# T2: 200 lines of 64 KB. Expect: partial metadata in the Fluent Forward copy, one
# record per line in the OTLP copy (check: partial.lines_over_16k_mode).
T2() {
	local shim=$1 g="--lines 200 --size 65536 --stderr-every 10" m t
	local d=$OUT/T2/tee-ff
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d"
	run_case T2 tee-ff "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T2 tee-ff "$g" "main=jsonfile:$d/main.log" "tee-ff=otlp:$d/ff-sock.jsonl"

	d=$OUT/T2/tee-ff-sync
	col_fresh tee
	lines_of m main_jsonfile "$d"; TEE_FF_ASYNC=false lines_of t tee_ff "$d"
	run_case T2 tee-ff-sync "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T2 tee-ff-sync "$g" "main=jsonfile:$d/main.log" "tee-ff-sync=otlp:$d/ff-sock.jsonl"

	d=$OUT/T2/tee-otlp
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_otlp "$d"
	run_case T2 tee-otlp "$shim" "$g" "${m[@]}" "${t[@]}"
	col_collect tee "$d"
	check T2 tee-otlp "$g" "main=jsonfile:$d/main.log" "tee-otlp=otlp:$d/otlp.jsonl"
	combine T2 "$shim"
}

# Disturbances for T3-T5, run while the container runs (after the started file + 2 s).
disturb_stop() { sleep 2; log "stop collector"; "$COL/stop.sh" tee >/dev/null; }
disturb_pause() {
	sleep 2; log "pause collector 5 s"; "$COL/pause.sh" tee >/dev/null
	sleep 5; "$COL/resume.sh" tee >/dev/null; log "resumed collector"
}
disturb_restart() { sleep 2; log "restart collector, 3 s down"; "$COL/restart.sh" tee 3 >/dev/null; }

# Shared body of T3-T5: a no-tee baseline, then tee-ff, tee-otlp and main otlp with
# the collector disturbed mid-run. 100,000 lines at 10,000 lines/s (about 10 s).
disturbed() {
	local T=$1 shim=$2 disturb=$3
	local g="--lines 100000 --size 100 --stderr-every 10 --rate 10000" m t d
	col_stop_all
	d=$OUT/$T/notee
	lines_of m main_jsonfile "$d"
	run_case "$T" notee "$shim" "$g" "${m[@]}"
	check "$T" notee "$g" "main=jsonfile:$d/main.log"

	local c
	for c in tee-ff tee-ff-sync tee-otlp main-otlp; do
		d=$OUT/$T/$c
		col_fresh tee
		case $c in
		tee-ff) lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d" ;;
		tee-ff-sync) lines_of m main_jsonfile "$d"; TEE_FF_ASYNC=false lines_of t tee_ff "$d" ;;
		tee-otlp) lines_of m main_jsonfile "$d"; lines_of t tee_otlp "$d" ;;
		main-otlp) m=(); lines_of t main_otlp "$d" ;;
		esac
		run_start "$T" "$c" "$shim" "$g" "${m[@]}" "${t[@]}"
		if wait_started 300; then "$disturb"; else log "$T/$c: runner did not start"; fi
		run_wait
		col_collect tee "$d"
		case $c in
		tee-ff) check "$T" "$c" "$g" "main=jsonfile:$d/main.log" "tee-ff=otlp:$d/ff-sock.jsonl" ;;
		tee-ff-sync) check "$T" "$c" "$g" "main=jsonfile:$d/main.log" "tee-ff-sync=otlp:$d/ff-sock.jsonl" ;;
		tee-otlp) check "$T" "$c" "$g" "main=jsonfile:$d/main.log" "tee-otlp=otlp:$d/otlp.jsonl" ;;
		main-otlp) check "$T" "$c" "$g" "main-otlp=otlp:$d/otlp.jsonl" ;;
		esac
	done
	combine "$T" "$shim"
}

# T3: collector stopped mid-run. Expect: main output complete, run time close to the
# no-tee baseline, drops counted in the stats files.
T3() { disturbed T3 "$1" disturb_stop; }
# T4: collector paused (SIGSTOP) for 5 s mid-run, then resumed.
T4() { disturbed T4 "$1" disturb_pause; }
# T5: collector restarted mid-run with 3 s down; loss measured per tee.
T5() { disturbed T5 "$1" disturb_restart; }

# T6: container labels (ECS + one custom). Expect: labels in both copies.
# Note: in upstream b17fca2 the json-file and fluentd main drivers do not receive
# --container-labels (only splunk does). Branch tee-poc passes them.
T6() {
	local shim=$1 g="--lines 1000 --size 100 --stderr-every 10" m t d
	local lab=(--labels "$LABELS_JSON")
	d=$OUT/T6/tee-ff
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d"
	run_case T6 tee-ff "$shim" "$g" "${lab[@]}" "${m[@]}" --shim-arg "json-file-labels=$LABEL_KEYS" \
		"${t[@]}" --shim-arg "tee-labels=$LABEL_KEYS"
	col_collect tee "$d"
	check T6 tee-ff "$g" "main=jsonfile:$d/main.log" "tee-ff=otlp:$d/ff-sock.jsonl"

	d=$OUT/T6/tee-otlp
	col_fresh tee
	lines_of m main_jsonfile "$d"; lines_of t tee_otlp "$d"
	run_case T6 tee-otlp "$shim" "$g" "${lab[@]}" "${m[@]}" --shim-arg "json-file-labels=$LABEL_KEYS" \
		"${t[@]}" --shim-arg "tee-labels=$LABEL_KEYS"
	col_collect tee "$d"
	check T6 tee-otlp "$g" "main=jsonfile:$d/main.log" "tee-otlp=otlp:$d/otlp.jsonl"

	# Main fluentd (second collector on 127.0.0.1:24225) + tee OTLP.
	d=$OUT/T6/mainff-tee-otlp
	col_fresh tee
	col_fresh main-fluentd
	lines_of t tee_otlp "$d"
	run_case T6 mainff-tee-otlp "$shim" "$g" "${lab[@]}" \
		--shim-arg log-driver=fluentd --shim-arg "fluentd-address=$MAIN_FF_ADDR" --shim-arg fluentd-tag=t6.main \
		"${t[@]}" --shim-arg "tee-labels=$LABEL_KEYS"
	col_collect tee "$d"
	col_collect main-fluentd "$d"
	check T6 mainff-tee-otlp "$g" "main-ff=otlp:$d/main-ff.jsonl" "tee-otlp=otlp:$d/otlp.jsonl"
	combine T6 "$shim"
}

# T7: --log-driver=otlp only. Expect: every line, with resource attributes
# (check: records_without_resource_attributes = 0, resource_attributes).
T7() {
	local shim=$1 g="--lines 100000 --size 100 --stderr-every 10" t d
	d=$OUT/T7/main-otlp
	col_fresh tee
	lines_of t main_otlp "$d"
	run_case T7 main-otlp "$shim" "$g" --labels "$LABELS_JSON" "${t[@]}"
	col_collect tee "$d"
	check T7 main-otlp "$g" "main-otlp=otlp:$d/otlp.jsonl"

	g="--lines 200 --size 65536 --stderr-every 10"
	d=$OUT/T7/main-otlp-64k
	col_fresh tee
	lines_of t main_otlp "$d"
	run_case T7 main-otlp-64k "$shim" "$g" --labels "$LABELS_JSON" "${t[@]}"
	col_collect tee "$d"
	check T7 main-otlp-64k "$g" "main-otlp=otlp:$d/otlp.jsonl"
	combine T7 "$shim"
}

# T8: overhead at 5,000 lines/s for 30 s: no tee vs Fluent Forward tee vs OTLP tee vs
# --log-driver=otlp (plus the upstream shim if BASE_SHIM exists). Compare shim_cpu_ms
# and shim_max_rss_kb.
T8() {
	local shim=$1 g="--lines 150000 --size 100 --stderr-every 10 --rate 5000" m t d r c s
	for r in $(seq 1 "$T8_REPEAT"); do
		for c in upstream notee tee-ff tee-ff-sync tee-otlp main-otlp; do
			s=$shim
			if [ "$c" = upstream ]; then
				[ -x "$BASE_SHIM" ] || continue
				s=$BASE_SHIM
			fi
			local name=$c
			[ "$T8_REPEAT" -gt 1 ] && name=$c-r$r
			d=$OUT/T8/$name
			col_fresh tee
			m=(); t=()
			case $c in
			upstream | notee) lines_of m main_jsonfile "$d" ;;
			tee-ff) lines_of m main_jsonfile "$d"; lines_of t tee_ff "$d" ;;
			tee-ff-sync) lines_of m main_jsonfile "$d"; TEE_FF_ASYNC=false lines_of t tee_ff "$d" ;;
			tee-otlp) lines_of m main_jsonfile "$d"; lines_of t tee_otlp "$d" ;;
			main-otlp) lines_of t main_otlp "$d" ;;
			esac
			run_case T8 "$name" "$s" "$g" "${m[@]}" "${t[@]}"
			col_collect tee "$d"
			case $c in
			upstream | notee) check T8 "$name" "$g" "main=jsonfile:$d/main.log" ;;
			tee-ff) check T8 "$name" "$g" "main=jsonfile:$d/main.log" "tee-ff=otlp:$d/ff-sock.jsonl" ;;
			tee-ff-sync) check T8 "$name" "$g" "main=jsonfile:$d/main.log" "tee-ff-sync=otlp:$d/ff-sock.jsonl" ;;
			tee-otlp) check T8 "$name" "$g" "main=jsonfile:$d/main.log" "tee-otlp=otlp:$d/otlp.jsonl" ;;
			main-otlp) check T8 "$name" "$g" "main-otlp=otlp:$d/otlp.jsonl" ;;
			esac
		done
	done
	combine T8 "$shim"
}

# cleanup: stop the collectors and delete leftover containers in the namespace.
cleanup() {
	col_stop_all
	"${RUN_CMD[@]}" --namespace "$NAMESPACE" --cleanup
}

# ---------------------------------------------------------------- main

main() {
	[ $# -ge 2 ] || { sed -n '2,25p' "$0"; exit 2; }
	local shim
	shim=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
	[ -x "$shim" ] || die "not an executable: $1"
	shift
	local list=("$@")
	[ "${list[*]}" = all ] && list=(T0 T1 T2 T3 T4 T5 T6 T7 T8)
	local s
	for s in "${list[@]}"; do
		case $s in
		T[0-8] | cleanup) ;;
		*) die "unknown scenario $s (T0..T8, all, cleanup)" ;;
		esac
	done
	preflight
	log "shim: $shim"
	for s in "${list[@]}"; do
		log "=== $s"
		"$s" "$shim"
	done
	col_stop_all
	log "done; results in $RES"
}

main "$@"
