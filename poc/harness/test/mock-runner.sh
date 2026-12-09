#!/usr/bin/env bash
# mock-runner.sh: accepts the runner's flags but runs gen -> shim through
# harness/direct-run.sh (no containerd, no root). Used only to test scenarios.sh:
#   RUNNER_CMD=harness/test/mock-runner.sh harness/scenarios.sh <shim> T0
# The JSON line has the runner's main fields; shim_max_rss_kb is null.
set -o pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
shim='' gen_args='' id=mock name='' labels='' started=''
args=()
while [ $# -gt 0 ]; do
	case $1 in
	--shim) shim=$2; shift ;;
	--gen-args) gen_args=$2; shift ;;
	--id) id=$2; shift ;;
	--name) name=$2; shift ;;
	--labels) labels=$2; shift ;;
	--started-file) started=$2; shift ;;
	--shim-arg) k=${2%%=*}; args+=("--${k#--}=${2#*=}"); shift ;;
	--namespace | --gen | --image | --timeout | --drain-timeout) shift ;;
	*) echo "mock-runner: unknown flag $1" >&2; exit 1 ;;
	esac
	shift
done
args+=("--container-id=$id" "--container-name=${name:-$id}")
[ -n "$labels" ] && args+=("--container-labels=$labels")
[ -n "$started" ] && date +%s%N >"$started"
out=$("$here/direct-run.sh" "$shim" "$gen_args" "${args[@]}") || true
python3 -I -c '
import json, sys
d = json.loads(sys.argv[1])
print(json.dumps({"id": sys.argv[2], "name": sys.argv[3], "duration_ms": d["gen_ms"],
    "exit_code": d["gen_exit"], "shim_cpu_ms": d["shim_cpu_ms"], "shim_max_rss_kb": None,
    "shim_exit": d["shim_exit"], "shim_ms": d["shim_ms"], "mock": True}))
' "$out" "$id" "${name:-$id}"
