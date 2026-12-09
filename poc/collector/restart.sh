#!/usr/bin/env bash
# restart.sh <config.yaml | name> [down_seconds] - stop, stay down for down_seconds
# (default 3), start again. The file exporters use append: true, so the output
# files keep the records from before the restart.
set -euo pipefail
here=$(dirname "${BASH_SOURCE[0]}")
down="${2:-3}"
"$here/stop.sh" "${1:-}"
sleep "$down"
"$here/start.sh" "${1:-}"
