# Local test kit for the tee proof of concept

These files ran from `/workplace/spanaik/shim-tee-poc/harness` and `/workplace/spanaik/shim-tee-poc/collector` on a Linux host with containerd 2.3.7, runc, and cgroup v1. The paths in the scripts and configurations are absolute paths on that host.

- `harness/`: a runner that starts test containers through containerd with the shim as the log output, a line generator, a Fluent Forward sender, a check script, and `scenarios.sh` with the scenarios T0 to T8. See `harness/README.md`.
- `collector/`: configurations and scripts for `otelcol-contrib` v0.150.1, which received the tee copies on `127.0.0.1` and on a Unix socket.

The binaries, the collector download, and the test output are not in this branch.
