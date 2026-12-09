# Shim tee PoC harness

These tools run containers through the local containerd. Their output goes to
shim-loggers-for-containerd (`binary://` log URI). A local OpenTelemetry Collector
receives the tee copies, and `check.py` compares each copy with the main output.

All listeners bind 127.0.0.1 or a Unix socket in `run/`. Nothing publishes a port.

## Layout

| Path | What |
|---|---|
| `shim-base/bin/shim-loggers-for-containerd` | upstream shim, worktree at `b17fca2` (no tee) |
| `harness/bin/gen` | static line generator (CGO_ENABLED=0), mounted at `/gen` in the container |
| `harness/bin/runner` | containerd v2 client that runs one container and prints one JSON line (needs root) |
| `harness/bin/ffsend` | test sender for Fluent Forward (fluent-logger-golang v1.9.0, the library of Docker's fluentd driver) |
| `harness/check.py` | compares outputs (run with `python3 -I`) |
| `harness/scenarios.sh` | scenarios T0-T8 |
| `harness/combine.py` | puts one scenario's files in `results/<T>.json` and prints a table |
| `harness/direct-run.sh` | runs gen -> shim without containerd and without root (quick checks) |
| `harness/test/mock-runner.sh` | stands in for the runner, using direct-run.sh, to test scenarios.sh without root |
| `collector/bin/otelcol-contrib` | otelcol-contrib 0.150.1 (components v0.150.0) |
| `collector/tee.yaml`, `collector/main-fluentd.yaml` | collector configs |
| `collector/{start,stop,pause,resume,restart}.sh` | collector control |
| `run/out/` | collector output files, and `run/out/<T>/<case>/` per run |
| `run/collector/<name>.{pid,log}` | collector pid and log |

## Build

```bash
cd /workplace/spanaik/shim-tee-poc
(cd harness/gen    && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o ../bin/gen .)
(cd harness/runner && go build -trimpath -o ../bin/runner . && go test ./...)
(cd harness/ffsend && CGO_ENABLED=0 go build -trimpath -o ../bin/ffsend .)
(cd shim-base && make build)    # upstream shim -> shim-base/bin/shim-loggers-for-containerd
```

All modules use dependencies that are already in the Go module cache (`GOPROXY=off` works).

## Collector

Release v0.150.0 of opentelemetry-collector-releases has only `otelcol-otlp` assets. It
has no otelcol-contrib. So we use v0.150.1: `collector/dl/otelcol-contrib_0.150.1_linux_amd64.tar.gz`,
SHA-256 `82d87c52ee28c9b8753b475494f23ab041f98e6d73a20f4ecbff248d88e29a33`, which matches
the release's `opentelemetry-collector-releases_otelcol-contrib_checksums.txt`. Its
components (otlp, fluentforward, file) are v0.150.0.

| Instance | Listener | Pipeline output |
|---|---|---|
| `tee` | OTLP/HTTP `127.0.0.1:4318` (gRPC off) | `run/out/otlp.jsonl` |
| `tee` | fluentforward `unix:///workplace/spanaik/shim-tee-poc/run/ff.sock` | `run/out/ff-sock.jsonl` |
| `tee` | fluentforward TCP `127.0.0.1:24224` (+ UDP heartbeat, same address) | `run/out/ff-tcp.jsonl` |
| `tee` | internal metrics `127.0.0.1:8888` | |
| `main-fluentd` | fluentforward TCP `127.0.0.1:24225` (+ UDP heartbeat) | `run/out/main-ff.jsonl` |
| `main-fluentd` | internal metrics `127.0.0.1:8889` | |

```bash
collector/start.sh tee            # or collector/start.sh collector/tee.yaml. Waits for "Everything is ready"
collector/start.sh main-fluentd
ss -ltnp | grep otelcol; ss -lunp | grep otelcol; ss -lxp | grep ff.sock
collector/pause.sh tee            # SIGSTOP (hung agent). resume.sh sends SIGCONT
collector/restart.sh tee 3        # stop, 3 s down, start
collector/stop.sh tee             # SIGTERM (SIGCONT if paused), SIGKILL after 10 s
curl -s 127.0.0.1:8888/metrics | grep -E 'otelcol_(receiver|exporter)_.*log_records'
```

`start.sh` uses umask 077. If no instance runs, it removes a stale `ff.sock`. The file
exporters use `append: true`, so a restart (T5) keeps the earlier records. Delete the
files yourself before a new run (scenarios.sh does this).

Config keys, checked with `otelcol-contrib validate` and with a running collector:
* fluentforward uses `endpoint` (Go field `ListenAddress`, `mapstructure:"endpoint"`).
  `listenAddress`, which the README names for Unix sockets, is rejected:
  `'fluentforwardreceiver.Config' has invalid keys: listenAddress`. `endpoint: unix:///path`
  listens on a Unix socket.
* The Fluent tag is in the record attribute `fluent.tag`. The README says `fluentd.tag`.

## Where the line text lands

| Output | Text | Other fields |
|---|---|---|
| json-file (`main.log`) | `log`, with `\n` at the end of the last part only | `stream`, `time`, `attrs` (labels/env from `--json-file-labels`) |
| fluentforward -> file exporter | **record body** (the receiver moves the Fluent field `log`, or `message`, into the body) | record attributes: `container_id`, `container_name`, `source` (stdout/stderr), `fluent.tag`, `partial_message`, `partial_id`, `partial_ordinal`, `partial_last`, label keys. The resource is empty. |
| OTLP -> file exporter | record body | resource and record attributes, as the sender sets them |

With the upstream shim, a 65,536-byte line comes out in 5 parts: 4 x 16,384 bytes and an
empty last part (`partial_last=true`, or json-file `{"log":"\n"}`). This was checked with
`direct-run.sh` and the real shim.

## Runner

```
sudo harness/bin/runner --shim <abs shim> --gen harness/bin/gen --gen-args '<gen args>' \
  [--shim-arg key=value ...] [--labels '<JSON>'] [--id ID] [--name NAME] \
  [--namespace shimtee-poc] [--image public.ecr.aws/docker/library/ubuntu:latest] \
  [--started-file F] [--drain-timeout 30s] [--timeout 15m] [--print-uri]
sudo harness/bin/runner --cleanup [--namespace shimtee-poc] [--remove-image]
```

* `--shim-arg k=v` becomes `--k=v` in the log URI query. containerd passes it to the shim
  as two arguments, `--k v`. The runner always adds `--container-id`, `--container-name`
  and, with `--labels`, `--container-labels` (re-encoded compact JSON. `url.Values`
  escapes it). `go test` in `harness/runner` checks this round trip.
* The namespace must start with `shimtee`. The runner never touches `moby` or other
  namespaces. `--cleanup` kills and deletes the tasks and containers in that namespace.
  It also removes active `*-snap` snapshots.
* Steps of a run:
  1. Pull and unpack the image (only the first time).
  2. Create a container with a new snapshot.
  3. Create the task. containerd starts the shim logger here.
  4. Start the task and wait for it to exit.
  5. Wait until the shim's pipes (fds 3 and 4) are empty. The runner reads FIONREAD
     through /proc. containerd keeps the pipes open until it deletes the task. When the
     shim gets SIGTERM, it stops reading. Without this wait, data in the pipes is lost.
  6. Delete the task. containerd waits for the shim to exit, up to 12 s.
  7. Delete the container and the snapshot.

  The deletes also run after an error and after Ctrl-C.
* Output is one JSON line. The main fields:
  * `id`, `exit_code`
  * `duration_ms`: time from task start to exit
  * `shim_cpu_ms`: utime + stime of the shim
  * `shim_max_rss_kb`: the highest VmHWM or VmRSS
* Extra fields:
  * `shim_pid`, `shim_samples`, `shim_user_ms`, `shim_sys_ms`, `shim_max_threads`
  * `drain_ms`: time from exit until the pipes are empty, and `drain_method`
  * `delete_ms`: time of the task delete, about `--cleanup-time`
  * `log_uri`, `error`, `cleanup_errors`
* The runner finds the shim in /proc: argv[0] is `--shim` and argv has
  `--container-id <id>`. It samples the shim every 200 ms.
* Exit code: 0 = ok, 2 = the container exited non-zero, 1 = runner error.

### Main driver flags (from the shim's init.go/args.go)

json-file: `--log-driver=json-file --log-path=<file>`. `--log-path` is required. The
shim creates the parent folder with mode 2750. Rotation: `--max-size=10m --max-file=3`,
optionally `--compress=true` (needs max-file >= 2 and max-size). Envelope extras:
`--json-file-labels=<keys>`, `--json-file-labels-regex`, `--json-file-env`,
`--json-file-env-regex`, `--json-file-tag`. The shim gives the values to moby unchanged.
moby checks them at writer start.

```bash
sudo harness/bin/runner --shim $SHIM --gen harness/bin/gen --gen-args '--lines 1000 --size 100' \
  --shim-arg log-driver=json-file --shim-arg log-path=$PWD/run/out/x/main.log \
  --shim-arg max-size=10m --shim-arg max-file=3 --id x1
```

fluentd: `--log-driver=fluentd --fluentd-address=tcp://127.0.0.1:24225` (or
`unix:///path`), `--fluentd-tag`, `--fluentd-async`, `--fluentd-sub-second-precision`
(default true), `--fluentd-buffer-limit`, `--fluentd-write-timeout` (default 5s).

```bash
collector/start.sh main-fluentd
sudo harness/bin/runner --shim $SHIM --gen harness/bin/gen --gen-args '--lines 1000 --size 100' \
  --shim-arg log-driver=fluentd --shim-arg fluentd-address=tcp://127.0.0.1:24225 \
  --shim-arg fluentd-tag=poc.main --id f1
collector/stop.sh main-fluentd     # flushes run/out/main-ff.jsonl
```

Common: `--mode=blocking|non-blocking`, `--max-buffer-size` (non-blocking only),
`--cleanup-time` (default 5s, max 12s), `--uid/--gid`.

Gotchas:
* In upstream `b17fca2`, json-file and fluentd do not get `--container-labels`. Only
  splunk calls `getDockerConfigs`. So `--json-file-labels` adds nothing there. Branch
  `tee-poc` (`cc3d4c3`) passes the labels to both drivers (`getDockerConfigsOrEmpty`).
* Bool flags (`fluentd-async`, `fluentd-sub-second-precision`, and a bool tee flag) arrive
  as two arguments, `--flag false`. pflag reads `--flag` as true and ignores `false`. In a
  log URI, false cannot be set.

## gen

`/gen --lines N --size S --rate R --stderr-every K [--start N] [--hold D]`. Each line is
`SSSSSSSSSS TAG PADDING`: a 10-digit sequence number, `OUT` or `ERR`, and padding where
byte i is `alphabet[(seq+i) % 62]`. `--size` counts bytes without the newline (minimum 16).
`--rate 0` writes as fast as it can. gen does one write per line. If seq % K == 0, the
line goes to stderr.

## check.py

```bash
python3 -I harness/check.py --expect-lines 100000 --expect-size 100 --expect-stderr-every 10 \
  --source main=jsonfile:run/out/T1/tee-ff/main.log \
  --source tee-ff=otlp:run/out/T1/tee-ff/ff-sock.jsonl [--source-container tee-ff=NAME] [--out F]
```

For each source, check.py reports:
* `records`, and `lines` after it joins the parts of split lines
* first, last, min and max sequence number
* `missing_count`, `missing_ranges`, `duplicates`
* `out_of_order` (per tag), `corrupt` (wrong padding or size), `stream_tag_mismatch`
* `sha256` over the lines sorted by sequence number
* `partial`: `records_with_partial_metadata`, `lines_from_multiple_records`,
  `max_records_per_line`, `incomplete_partial_lines`, and `lines_over_16k_mode`
  (`joined` = one record per line, `parts` = split)
* `text_location`, and `records_without_resource_attributes`
* `resource_attributes` and `record_attributes`: key, number of records, up to 3 values

After the sources: `matches_expected`, `comparison` (each source against the first), and
`summary` (one verdict per source). json-file has no explicit partial metadata. For
json-file, `records_with_partial_metadata` counts the entries without a trailing newline.

## Checks without root

```bash
collector/start.sh tee; collector/start.sh main-fluentd
curl -s -H 'Content-Type: application/json' --data-binary @run/val/otlp-req-0.json http://127.0.0.1:4318/v1/logs
harness/bin/ffsend --address unix://$PWD/run/ff.sock --lines 20 --size 100 --stderr-every 5
harness/bin/ffsend --address tcp://127.0.0.1:24224 --lines 20 --size 100 --stderr-every 5 --skip 7,8 --swap 12
harness/direct-run.sh shim-base/bin/shim-loggers-for-containerd "--lines 2000 --size 100 --stderr-every 10" \
  --log-driver=json-file --log-path=$PWD/run/out/direct/jf/main.log --container-id=d1 --container-name=d1 --cleanup-time=1s
collector/stop.sh tee; collector/stop.sh main-fluentd
python3 -I harness/check.py --expect-lines 20 --expect-size 100 --expect-stderr-every 5 \
  --source curl=otlp:run/out/otlp.jsonl --source sock=otlp:run/out/ff-sock.jsonl --source tcp=otlp:run/out/ff-tcp.jsonl
```

`direct-run.sh` also works with the tee shim. Use it to test tee flags quickly without
containerd. After gen exits, the shim sees EOF. So this path does not have the SIGTERM race.

## Scenarios

Run as your normal user, not with sudo. The script runs `sudo -v` once, keeps it fresh,
and runs only the runner as `sudo -n`. Collectors and check.py run as you.
`SHIM_AS_USER=1` (the default) passes your `--uid/--gid` to the shim, so the json-file
and stats files belong to you. With `SHIM_AS_USER=0` the shim stays root and the script
runs `sudo chown` on the case folder.

```bash
cd /workplace/spanaik/shim-tee-poc
SHIM=/abs/path/to/tee/shim-loggers-for-containerd     # Agent A/B build
harness/scenarios.sh $SHIM T0          # smoke test: 1000 lines, json-file, no tee (pulls the image)
harness/scenarios.sh $SHIM T1          # 100k x 100 B, json-file main, tee-ff (unix) and tee-otlp
T1_TCP=1 harness/scenarios.sh $SHIM T1 # also a tee to Fluent Forward over TCP 24224
harness/scenarios.sh $SHIM T2          # 200 x 64 KB: partial in the FF copy, joined in the OTLP copy
harness/scenarios.sh $SHIM T3          # collector stopped 2 s into a 10 s run (notee, tee-ff, tee-otlp, main-otlp)
harness/scenarios.sh $SHIM T4          # collector paused 5 s (SIGSTOP/SIGCONT)
harness/scenarios.sh $SHIM T5          # collector restarted, 3 s down
harness/scenarios.sh $SHIM T6          # ECS labels + poc.custom: tee-ff, tee-otlp, main fluentd + tee-otlp
harness/scenarios.sh $SHIM T7          # --log-driver=otlp only (100k x 100 B, and 200 x 64 KB)
T8_REPEAT=3 harness/scenarios.sh $SHIM T8   # 5000 lines/s for 30 s: upstream, notee, tee-ff, tee-otlp, main-otlp
harness/scenarios.sh $SHIM all         # T0..T8
EXTRA_SHIM_ARGS="mode=non-blocking max-buffer-size=4m" harness/scenarios.sh $SHIM T3
```

Every case writes `run/out/<T>/<case>/` (main.log, collector files, `tee-stats.json` /
`otlp-stats.json`, runner.log, check.err), `harness/results/<T>/<case>.{runner,check,tee-stats,otlp-stats}.json`
and `harness/results/<T>.json`. Each case starts a fresh collector and stops it before
moving its files, so the files are complete. T3-T5 disturb the collector 2 s after the
runner writes `--started-file`. T8's `upstream` case uses `BASE_SHIM`
(default `shim-base/bin/shim-loggers-for-containerd`).

Tee flags used (Agent A): `--tee-log-driver=fluentd|otlp`,
`--tee-fluentd-address=unix:///workplace/spanaik/shim-tee-poc/run/ff.sock`,
`--tee-fluentd-async=true`, `--tee-otlp-endpoint=http://127.0.0.1:4318/v1/logs`,
`--tee-max-buffer-size=1m`, `--tee-labels=<keys>`, `--tee-stats-file=<path>`. Main otlp:
`--log-driver=otlp --otlp-endpoint=... --otlp-stats-file=<path>`. The upstream shim fails
on these flags. That is expected for tee cases run with shim-base.

Test scenarios.sh without root (gen -> shim directly, no containerd):

```bash
RESULTS_DIR=$PWD/run/mock-results RUNNER_CMD=$PWD/harness/test/mock-runner.sh \
  harness/scenarios.sh shim-base/bin/shim-loggers-for-containerd T0 T3
```

## Cleanup

```bash
harness/scenarios.sh $SHIM cleanup                     # stop collectors + runner --cleanup
# or by hand:
collector/stop.sh tee; collector/stop.sh main-fluentd
sudo harness/bin/runner --cleanup --namespace shimtee-poc                  # containers, tasks, snapshots
sudo harness/bin/runner --cleanup --namespace shimtee-poc --remove-image   # also the ubuntu image
rm -rf run/out run/val run/mock-results run/direct.* harness/results/*
git -C shim worktree remove ../shim-base                                   # baseline worktree
```
