#!/usr/bin/env python3
"""Combine the per-case files of one scenario into results/<T>.json and print a table.

Usage: python3 -I harness/combine.py <results dir> <T> [key=value ...]

Reads <results dir>/<T>/<case>.runner.json, <case>.check.json and any other
<case>.<kind>.json (tee-stats, otlp-stats), and writes <results dir>/<T>.json:
  {"scenario": T, "meta": {key: value ...}, "cases": {case: {"runner": ..., "check": ..., ...}}}
"""

import json
import os
import sys
from collections import OrderedDict


def load(path):
    try:
        with open(path) as fh:
            text = fh.read().strip()
    except OSError as e:
        return {"error": str(e)}
    if not text:
        return {"error": "empty file"}
    try:
        return json.loads(text.splitlines()[-1]) if path.endswith(".runner.json") else json.loads(text)
    except ValueError:
        return {"error": "not JSON", "text": text[:500]}


def main():
    if len(sys.argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    res_dir, scen = sys.argv[1], sys.argv[2]
    meta = OrderedDict(kv.split("=", 1) for kv in sys.argv[3:] if "=" in kv)
    d = os.path.join(res_dir, scen)
    cases = OrderedDict()
    for name in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if not name.endswith(".json"):
            continue
        case, _, kind = name[:-5].rpartition(".")
        if not case:
            continue
        cases.setdefault(case, OrderedDict())[kind] = load(os.path.join(d, name))
    # Keep the order in which the cases ran (runner start time).
    def started(item):
        return item[1].get("runner", {}).get("started_at") or "~"
    cases = OrderedDict(sorted(cases.items(), key=started))
    out = OrderedDict([("scenario", scen), ("meta", meta), ("cases", cases)])
    with open(os.path.join(res_dir, scen + ".json"), "w") as fh:
        json.dump(out, fh, indent=2)
        fh.write("\n")

    base = None
    for case, c in cases.items():
        if case.startswith("notee"):
            base = c.get("runner", {}).get("duration_ms")
            break
    print("%-22s %10s %8s %5s %10s %10s  %s" % ("case", "dur_ms", "vs_notee", "exit", "shim_cpu", "max_rss_kb", "check"))
    for case, c in cases.items():
        r = c.get("runner", {})
        dur = r.get("duration_ms")
        rel = ("%+.0f%%" % (100.0 * (dur - base) / base)) if (base and dur is not None) else "-"
        chk = c.get("check", {}).get("summary", {})
        chk_s = "; ".join("%s: %s" % (k, v) for k, v in chk.items()) if chk else c.get("check", {}).get("error", "-")
        print("%-22s %10s %8s %5s %10s %10s  %s" % (
            case, "%.0f" % dur if dur is not None else "-", rel, r.get("exit_code", "-"),
            "%.0f" % r["shim_cpu_ms"] if "shim_cpu_ms" in r else "-", r.get("shim_max_rss_kb", "-"),
            (r.get("error") + " | " if r.get("error") else "") + chk_s))
    return 0


if __name__ == "__main__":
    sys.exit(main())
