#!/usr/bin/env python3
"""Compare the log lines that arrived at each output of a shim run.

Run with the isolated interpreter:  python3 -I harness/check.py --source ... [--expect-...]

A source is  NAME=FORMAT:PATH[,PATH...]
  FORMAT jsonfile  Docker json-file lines {"log": "...\\n", "stream": ..., "attrs": {...}}.
                   Rotated siblings PATH.1 .. PATH.N (and .gz) are read too, oldest first.
                   A line split by the shim (over 16 KB) is several entries; every entry but
                   the last has no trailing newline. They are joined per stream.
  FORMAT otlp      Collector file exporter output: one OTLP JSON ExportLogsServiceRequest
                   per line (resourceLogs/scopeLogs/logRecords). Used for both the OTLP
                   receiver and the fluentforward receiver output.
                   Line text: the record body (string). The fluentforward receiver puts the
                   Fluent record field "log" (or "message") in the body and every other field
                   in record attributes. If the body is empty and a "log" attribute exists,
                   that is used and counted under text_location.
                   Partial metadata: record attributes partial_message/partial_id/
                   partial_ordinal/partial_last (Docker fluentd driver), or any attribute whose
                   key ends in partial_id / partial.id etc. Parts are joined by id and ordinal.

Lines are the harness/gen format "SSSSSSSSSS TAG PADDING" (see harness/gen/main.go), so each
line can be checked on its own. With --expect-lines/--expect-size/--expect-stderr-every the
expected set and hash are rebuilt and every source is compared with it.

sha256 is over the line texts sorted by sequence number, each followed by "\\n", so it does not
depend on how stdout and stderr lines interleave.
Out-of-order counts are per stream tag (OUT, ERR): a line whose sequence number is lower than
the previous line with the same tag.
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import sys
from collections import Counter, OrderedDict, defaultdict

ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
HEADER_LEN = 15
SHIM_PARTIAL_BYTES = 16384
LINE_RE = re.compile(r"^(\d{10}) (OUT|ERR) ", re.S)
STREAM_KEYS = ("source", "log.iostream", "stream", "iostream")
CONTAINER_NAME_KEYS = ("container_name", "container.name")
MAX_VALUES = 3


class Padding:
    """Rebuilds the gen padding: byte i of line seq is ALPHABET[(seq + i) % 62]."""

    def __init__(self):
        self.rep = ALPHABET * 2

    def get(self, seq, n):
        need = n + len(ALPHABET)
        if len(self.rep) < need:
            self.rep = ALPHABET * (need // len(ALPHABET) + 2)
        off = seq % len(ALPHABET)
        return self.rep[off:off + n]


PAD = Padding()


def gen_line(seq, size, stderr_every):
    tag = "ERR" if stderr_every and seq % stderr_every == 0 else "OUT"
    return "%010d %s " % (seq, tag) + PAD.get(seq, size - HEADER_LEN)


# --------------------------------------------------------------------------- readers

def otlp_value(v):
    """Converts an OTLP JSON AnyValue to a Python value."""
    if not isinstance(v, dict):
        return v
    for k in ("stringValue", "boolValue", "doubleValue", "bytesValue"):
        if k in v:
            return v[k]
    if "intValue" in v:
        try:
            return int(v["intValue"])
        except (TypeError, ValueError):
            return v["intValue"]
    if "arrayValue" in v:
        return [otlp_value(x) for x in v["arrayValue"].get("values", [])]
    if "kvlistValue" in v:
        return {kv.get("key"): otlp_value(kv.get("value", {})) for kv in v["kvlistValue"].get("values", [])}
    return None


def otlp_attrs(lst):
    return {a.get("key"): otlp_value(a.get("value", {})) for a in (lst or [])}


def rotated_paths(path):
    """PATH plus rotated siblings, oldest first (PATH.N ... PATH.1, PATH)."""
    d, base = os.path.split(path)
    rot = []
    if os.path.isdir(d or "."):
        for name in os.listdir(d or "."):
            m = re.fullmatch(re.escape(base) + r"\.(\d+)(\.gz)?", name)
            if m:
                rot.append((int(m.group(1)), os.path.join(d, name)))
    rot.sort(reverse=True)
    return [p for _, p in rot] + [path]


def open_text(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="surrogateescape")
    return open(path, "r", encoding="utf-8", errors="surrogateescape")


def read_jsonfile(paths, stats):
    for path in paths:
        with open_text(path) as fh:
            for raw in fh:
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    e = json.loads(raw)
                except ValueError:
                    stats["bad_json_lines"] += 1
                    continue
                stats["records"] += 1
                attrs = e.get("attrs") or {}
                yield {
                    "text": e.get("log", ""),
                    "stream": e.get("stream"),
                    "res": {},
                    "rec": attrs,
                    "loc": "log",
                }


def read_otlp(paths, stats):
    for path in paths:
        with open_text(path) as fh:
            for raw in fh:
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    doc = json.loads(raw)
                except ValueError:
                    stats["bad_json_lines"] += 1
                    continue
                stats["export_requests"] += 1
                for rl in doc.get("resourceLogs", []):
                    res = otlp_attrs((rl.get("resource") or {}).get("attributes"))
                    for sl in rl.get("scopeLogs", []):
                        for lr in sl.get("logRecords", []):
                            stats["records"] += 1
                            rec = otlp_attrs(lr.get("attributes"))
                            body = otlp_value(lr.get("body", {})) if "body" in lr else None
                            loc = "body"
                            if isinstance(body, dict):
                                if "log" in body:
                                    body, loc = body["log"], "body.log"
                                elif "message" in body:
                                    body, loc = body["message"], "body.message"
                            if body in (None, "") and isinstance(rec.get("log"), str) and rec.get("log"):
                                body, loc = rec["log"], "attr:log"
                            if body is None:
                                body, loc = "", "none"
                            if not isinstance(body, str):
                                body, loc = json.dumps(body), loc + "(non-string)"
                            stream = None
                            for k in STREAM_KEYS:
                                if isinstance(rec.get(k), str):
                                    stream = rec[k]
                                    break
                            yield {"text": body, "stream": stream, "res": res, "rec": rec, "loc": loc}


def as_bool(v):
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("true", "1", "yes")


def partial_info(rec):
    """Returns (has_partial_metadata, id, ordinal, last) from record attributes."""
    keys = [k for k in rec if k and "partial" in k.lower()]
    if not keys:
        return False, None, None, None
    pid = ordinal = last = None
    flag = None
    for k in keys:
        kl = k.lower()
        if kl.endswith(("partial_id", "partial.id")):
            pid = str(rec[k])
        elif kl.endswith(("partial_ordinal", "partial.ordinal")):
            try:
                ordinal = int(rec[k])
            except (TypeError, ValueError):
                ordinal = None
        elif kl.endswith(("partial_last", "partial.last")):
            last = as_bool(rec[k])
        elif kl.endswith(("partial_message", "partial")):
            flag = as_bool(rec[k])
    if flag is False and pid is None:
        return False, None, None, None
    return True, pid, ordinal, last


# --------------------------------------------------------------------------- assembly

def assemble_jsonfile(records):
    """Joins json-file entries per stream until one ends with a newline."""
    pending = {}
    order = 0
    for r in records:
        s = r["stream"] or "unknown"
        cur = pending.get(s)
        if cur is None:
            cur = {"parts": [], "first": r, "order": order}
            order += 1
            pending[s] = cur
        cur["parts"].append(r["text"])
        if r["text"].endswith("\n"):
            del pending[s]
            text = "".join(cur["parts"])[:-1]
            yield cur["order"], text, cur["first"], len(cur["parts"]), True, len(cur["parts"]) > 1
    for s, cur in pending.items():
        yield cur["order"], "".join(cur["parts"]), cur["first"], len(cur["parts"]), False, True


def assemble_otlp(records, pstats):
    """Joins records that carry partial metadata (by id, ordered by ordinal)."""
    groups = OrderedDict()  # key -> dict
    no_id_open = {}         # stream -> key, for partial records without an id
    order = 0
    for r in records:
        has, pid, ordinal, last = partial_info(r["rec"])
        if not has:
            yield order, r["text"], r, 1, True, False
            order += 1
            continue
        pstats["records_with_partial_metadata"] += 1
        if pid is None:
            s = r["stream"] or "unknown"
            key = no_id_open.get(s)
            if key is None:
                key = ("noid", s, order)
                no_id_open[s] = key
        else:
            key = ("id", pid)
        g = groups.get(key)
        if g is None:
            g = {"parts": [], "first": r, "order": order, "last": False}
            order += 1
            groups[key] = g
        g["parts"].append((ordinal if ordinal is not None else len(g["parts"]) + 1, r["text"]))
        if last:
            g["last"] = True
            if pid is None:
                no_id_open.pop(r["stream"] or "unknown", None)
    for g in groups.values():
        parts = sorted(g["parts"], key=lambda p: p[0])
        text = "".join(p[1] for p in parts)
        yield g["order"], text, g["first"], len(parts), g["last"], True


# --------------------------------------------------------------------------- analysis

def ranges(sorted_ints):
    out = []
    for n in sorted_ints:
        if out and n == out[-1][1] + 1:
            out[-1][1] = n
        else:
            out.append([n, n])
    return out


def add_attr(table, attrs):
    for k, v in attrs.items():
        e = table.setdefault(k, {"records": 0, "values": []})
        e["records"] += 1
        sv = v if isinstance(v, (str, int, float, bool)) or v is None else json.dumps(v, sort_keys=True)
        if isinstance(sv, str) and len(sv) > 200:
            sv = sv[:200] + "..."
        if len(e["values"]) < MAX_VALUES and sv not in e["values"]:
            e["values"].append(sv)


def analyze(name, fmt, paths, args, container=None):
    stats = Counter()
    pstats = Counter()
    res_attrs, rec_attrs = {}, {}
    text_loc = Counter()
    streams = Counter()
    filtered = Counter()

    reader = read_jsonfile(paths, stats) if fmt == "jsonfile" else read_otlp(paths, stats)

    def filtered_records():
        for r in reader:
            if container:
                cname = None
                for src in (r["rec"], r["res"]):
                    for k in CONTAINER_NAME_KEYS:
                        if isinstance(src.get(k), str):
                            cname = src[k]
                            break
                    if cname:
                        break
                if cname is not None and cname != container:
                    filtered["records"] += 1
                    continue
            text_loc[r["loc"]] += 1
            add_attr(res_attrs, r["res"])
            add_attr(rec_attrs, r["rec"])
            if not r["res"]:
                stats["records_without_resource_attributes"] += 1
            yield r

    if fmt == "jsonfile":
        assembled = assemble_jsonfile(filtered_records())
    else:
        assembled = assemble_otlp(filtered_records(), pstats)
    lines = sorted(assembled, key=lambda x: x[0])

    seqs = []
    by_seq = []          # (seq, text) for hashing
    last_by_tag = {}
    ooo = Counter()
    unparsable, unparsable_samples = 0, []
    corrupt, corrupt_samples = 0, []
    tag_mismatch = 0
    stream_tag_mismatch = 0
    trailing_newline = 0
    lengths = []
    long_joined = long_parts = 0
    multi = 0
    incomplete = 0
    max_parts = 0
    for _, text, first, nparts, complete, was_partial in lines:
        if fmt != "jsonfile" and text.endswith("\n"):
            trailing_newline += 1
            text = text[:-1]
        if nparts > 1:
            multi += 1
        if was_partial and fmt == "jsonfile":
            pstats["records_with_partial_metadata"] += nparts - (1 if complete else 0)
        if not complete:
            incomplete += 1
        max_parts = max(max_parts, nparts)
        lengths.append(len(text))
        if len(text) > SHIM_PARTIAL_BYTES:
            if nparts == 1:
                long_joined += 1
            else:
                long_parts += 1
        s = first["stream"] or "unknown"
        streams[s] += 1
        m = LINE_RE.match(text)
        if not m:
            unparsable += 1
            if len(unparsable_samples) < 3:
                unparsable_samples.append(text[:80])
            continue
        seq, tag = int(m.group(1)), m.group(2)
        seqs.append(seq)
        by_seq.append((seq, text))
        if (tag == "OUT" and s == "stderr") or (tag == "ERR" and s == "stdout"):
            stream_tag_mismatch += 1
        if args.expect_stderr_every is not None:
            want = "ERR" if args.expect_stderr_every and seq % args.expect_stderr_every == 0 else "OUT"
            if tag != want:
                tag_mismatch += 1
        if tag in last_by_tag and seq < last_by_tag[tag]:
            ooo[tag] += 1
        last_by_tag[tag] = seq
        pad_ok = text[HEADER_LEN:] == PAD.get(seq, len(text) - HEADER_LEN)
        size_ok = args.expect_size is None or len(text) == args.expect_size
        if not (pad_ok and size_ok):
            corrupt += 1
            if len(corrupt_samples) < 3:
                corrupt_samples.append({"seq": seq, "len": len(text), "pad_ok": pad_ok})

    by_seq.sort(key=lambda x: x[0])
    h = hashlib.sha256()
    for _, t in by_seq:
        h.update(t.encode("utf-8", "surrogateescape"))
        h.update(b"\n")
    uniq = sorted(set(seqs))
    if args.expect_lines is not None:
        lo, hi = args.expect_start, args.expect_start + args.expect_lines - 1
    elif uniq:
        lo, hi = uniq[0], uniq[-1]
    else:
        lo, hi = 1, 0
    present = set(uniq)
    missing = [n for n in range(lo, hi + 1) if n not in present]
    mr = ranges(missing)
    extra = sum(1 for n in uniq if n < lo or n > hi)

    if long_joined and long_parts:
        long_mode = "mixed"
    elif long_joined:
        long_mode = "joined"
    elif long_parts:
        long_mode = "parts"
    else:
        long_mode = "none"

    out = OrderedDict()
    out["format"] = fmt
    out["paths"] = paths
    out["records"] = stats["records"]
    if fmt == "otlp":
        out["export_requests"] = stats["export_requests"]
    out["lines"] = len(lines)
    out["bad_json_lines"] = stats["bad_json_lines"]
    if container:
        out["container_filter"] = container
        out["filtered_out_records"] = filtered["records"]
    out["text_location"] = dict(text_loc)
    out["streams"] = dict(streams)
    out["first_seq"] = seqs[0] if seqs else None
    out["last_seq"] = seqs[-1] if seqs else None
    out["min_seq"] = uniq[0] if uniq else None
    out["max_seq"] = uniq[-1] if uniq else None
    out["unique_seqs"] = len(uniq)
    out["duplicates"] = len(seqs) - len(uniq)
    out["missing_count"] = len(missing)
    out["missing_ranges"] = mr[: args.max_ranges]
    out["missing_ranges_total"] = len(mr)
    out["seqs_outside_expected_range"] = extra
    out["out_of_order"] = {"OUT": ooo["OUT"], "ERR": ooo["ERR"], "total": ooo["OUT"] + ooo["ERR"]}
    out["unparsable"] = unparsable
    if unparsable_samples:
        out["unparsable_samples"] = unparsable_samples
    out["corrupt"] = corrupt
    if corrupt_samples:
        out["corrupt_samples"] = corrupt_samples
    out["tag_rule_mismatch"] = tag_mismatch
    out["stream_tag_mismatch"] = stream_tag_mismatch
    if fmt != "jsonfile":
        out["trailing_newline_in_text"] = trailing_newline
    out["sha256"] = h.hexdigest()
    out["line_length"] = {"min": min(lengths) if lengths else None, "max": max(lengths) if lengths else None}
    out["partial"] = {
        "records_with_partial_metadata": pstats["records_with_partial_metadata"],
        "lines_from_multiple_records": multi,
        "max_records_per_line": max_parts,
        "incomplete_partial_lines": incomplete,
        "lines_over_16k": long_joined + long_parts,
        "lines_over_16k_mode": long_mode,
    }
    out["records_without_resource_attributes"] = stats["records_without_resource_attributes"]
    out["resource_attributes"] = dict(sorted(res_attrs.items()))
    out["record_attributes"] = dict(sorted(rec_attrs.items()))
    return out, set(uniq)


def verdict(o, expected):
    problems = []
    if expected and o["lines"] != expected["lines"]:
        problems.append("%d/%d lines" % (o["lines"], expected["lines"]))
    if o["missing_count"]:
        problems.append("%d missing in %d ranges" % (o["missing_count"], o["missing_ranges_total"]))
    for k in ("duplicates", "unparsable", "corrupt", "tag_rule_mismatch", "stream_tag_mismatch", "bad_json_lines"):
        if o.get(k):
            problems.append("%s=%d" % (k, o[k]))
    if o["out_of_order"]["total"]:
        problems.append("out_of_order=%d" % o["out_of_order"]["total"])
    if o["partial"]["incomplete_partial_lines"]:
        problems.append("incomplete_partial_lines=%d" % o["partial"]["incomplete_partial_lines"])
    if expected and o["sha256"] != expected["sha256"]:
        problems.append("sha256 differs from expected")
    if not problems:
        return "OK: %d lines, none missing, in order%s" % (
            o["lines"], ", sha256 matches expected" if expected else "")
    return "PROBLEM: " + ", ".join(problems)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", action="append", required=True, metavar="NAME=FORMAT:PATH[,PATH]",
                    help="output to check; repeatable; the first one is the reference for comparisons")
    ap.add_argument("--expect-lines", type=int, help="gen --lines")
    ap.add_argument("--expect-size", type=int, help="gen --size")
    ap.add_argument("--expect-stderr-every", type=int, help="gen --stderr-every")
    ap.add_argument("--expect-start", type=int, default=1, help="gen --start (default 1)")
    ap.add_argument("--container", help="only records whose container_name/container.name is this (records without one are kept)")
    ap.add_argument("--source-container", action="append", default=[], metavar="NAME=CONTAINER",
                    help="like --container, for one source only (overrides --container)")
    ap.add_argument("--max-ranges", type=int, default=50, help="missing ranges to list (default 50)")
    ap.add_argument("--allow-missing-file", action="store_true", help="treat a missing file as an empty source")
    ap.add_argument("--out", help="also write the JSON report to this file")
    args = ap.parse_args()

    expected = None
    if args.expect_lines is not None:
        if args.expect_size is None or args.expect_stderr_every is None:
            ap.error("--expect-lines needs --expect-size and --expect-stderr-every")
        h = hashlib.sha256()
        for seq in range(args.expect_start, args.expect_start + args.expect_lines):
            h.update(gen_line(seq, args.expect_size, args.expect_stderr_every).encode())
            h.update(b"\n")
        expected = OrderedDict([
            ("lines", args.expect_lines), ("size", args.expect_size),
            ("stderr_every", args.expect_stderr_every), ("start", args.expect_start),
            ("sha256", h.hexdigest()),
        ])

    per_source_container = {}
    for spec in args.source_container:
        n, sep, c = spec.partition("=")
        if not sep or not n:
            ap.error("bad --source-container %r (want NAME=CONTAINER)" % spec)
        per_source_container[n] = c

    report = OrderedDict()
    if expected:
        report["expected"] = expected
    report["sources"] = OrderedDict()
    seqsets = OrderedDict()
    for spec in args.source:
        name, sep, rest = spec.partition("=")
        fmt, sep2, pathspec = rest.partition(":")
        if not sep or not sep2 or fmt not in ("jsonfile", "otlp") or not name:
            ap.error("bad --source %r (want NAME=jsonfile:PATH or NAME=otlp:PATH)" % spec)
        paths = []
        for p in pathspec.split(","):
            if fmt == "jsonfile":
                paths.extend(q for q in rotated_paths(p) if os.path.exists(q) or q == p)
            else:
                paths.append(p)
        missing_files = [p for p in paths if not os.path.exists(p)]
        if missing_files:
            if not args.allow_missing_file:
                ap.error("%s: file not found: %s" % (name, ", ".join(missing_files)))
            paths = [p for p in paths if os.path.exists(p)]
        o, seqset = analyze(name, fmt, paths, args, per_source_container.get(name, args.container))
        if missing_files:
            o["missing_files"] = missing_files
        o["verdict"] = verdict(o, expected)
        if expected:
            o["matches_expected"] = (o["sha256"] == expected["sha256"] and o["lines"] == expected["lines"])
        report["sources"][name] = o
        seqsets[name] = seqset

    names = list(report["sources"])
    if len(names) > 1:
        ref = names[0]
        comps = []
        for other in names[1:]:
            a, b = report["sources"][ref], report["sources"][other]
            comps.append(OrderedDict([
                ("a", ref), ("b", other),
                ("same_sha256", a["sha256"] == b["sha256"]),
                ("lines_a", a["lines"]), ("lines_b", b["lines"]),
                ("seqs_only_in_a", len(seqsets[ref] - seqsets[other])),
                ("seqs_only_in_b", len(seqsets[other] - seqsets[ref])),
            ]))
        report["comparison"] = comps
    report["summary"] = OrderedDict((n, report["sources"][n]["verdict"]) for n in names)

    text = json.dumps(report, indent=2)
    if args.out:
        with open(args.out, "w") as fh:
            fh.write(text + "\n")
    print(text)


if __name__ == "__main__":
    sys.exit(main())
