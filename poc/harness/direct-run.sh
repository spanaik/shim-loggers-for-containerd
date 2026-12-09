#!/usr/bin/env bash
# direct-run.sh <shim binary> "<gen args>" [shim flags ...]
#
# Runs gen -> shim logger WITHOUT containerd and without root, for quick checks of
# drivers and of check.py. The shim gets the container stdout/stderr on fds 3 and 4
# and closes fd 5 when ready, as under containerd (core/runtime/v2/logging).
# Difference from containerd: the shim sees EOF as soon as gen exits (containerd
# keeps the pipes open until the task is deleted and then sends SIGTERM).
#
# Example:
#   harness/direct-run.sh shim-base/bin/shim-loggers-for-containerd "--lines 1000 --size 100" \
#     --log-driver=json-file --log-path=$PWD/run/out/direct/main.log \
#     --container-id=direct-1 --container-name=direct-1
set -euo pipefail
umask 077
[ $# -ge 2 ] || { echo "usage: $0 <shim> \"<gen args>\" [shim flags ...]" >&2; exit 2; }
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
poc=$(dirname "$here")
shim=$1
gen_args=$2
shift 2
mkdir -p "$poc/run"
tmp=$(mktemp -d "$poc/run/direct.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
mkfifo "$tmp/out" "$tmp/err"

# gen opens out then err for writing; the shim opens them for reading in the same
# order, so neither side blocks for ever.
# shellcheck disable=SC2086
"$here/bin/gen" $gen_args >"$tmp/out" 2>"$tmp/err" &
gen_pid=$!
t0=$(date +%s%N)
# The subshell's "times" reports the CPU time of its only child, the shim.
(
	rc=0
	"$shim" "$@" 3<"$tmp/out" 4<"$tmp/err" 5>/dev/null || rc=$?
	times >"$tmp/times"
	exit $rc
) &
shim_pid=$!
gen_rc=0
wait "$gen_pid" || gen_rc=$?
t1=$(date +%s%N)
shim_rc=0
wait "$shim_pid" || shim_rc=$?
t2=$(date +%s%N)
# times line 2: children user and sys, like 0m1.230s 0m0.450s
cpu_ms=$(sed -n 2p "$tmp/times" | awk '{
	t = 0
	for (i = 1; i <= 2; i++) { split($i, p, "m"); sub("s", "", p[2]); t += p[1] * 60 + p[2] }
	printf "%d", t * 1000 }')
printf '{"gen_exit":%d,"shim_exit":%d,"gen_ms":%d,"shim_ms":%d,"shim_cpu_ms":%s}\n' \
	"$gen_rc" "$shim_rc" $(((t1 - t0) / 1000000)) $(((t2 - t0) / 1000000)) "${cpu_ms:-null}"
