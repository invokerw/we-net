"""Verify we-net recovery with and without Linux netem in disposable network namespaces.

Run on Linux: python3 scripts/linux_netem.py ./wenetbench ./netem-results
Requires iproute2, util-linux and permission to create a network namespace.
"""

import argparse
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time


ENDPOINTS = {
    "tcp": "tcp://127.0.0.1:17001",
    "ws": "ws://127.0.0.1:17002/game",
    "kcp": "kcp://127.0.0.1:17003",
}
NETEM = ["limit", "4096", "delay", "25ms", "5ms", "loss", "random", "1%"]
PLAYERS, RATE, SECONDS, DISCONNECT_EVERY = 8, 20, 12, 3
CASES = [*ENDPOINTS, "rotate"]


def qdisc():
    data = subprocess.check_output(["tc", "-j", "-s", "qdisc", "show", "dev", "lo"])
    return next(row for row in json.loads(data) if row.get("root"))


def run_clients(binary, endpoints, report_path):
    env = {**os.environ, "GOMAXPROCS": "2", "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}
    with tempfile.TemporaryDirectory() as tmp:
        key = Path(tmp) / "bench.pub"
        serve = [binary, "serve", "-public-key-out", key]
        for endpoint in endpoints:
            serve += ["-listen", endpoint]
        with subprocess.Popen(serve, env=env, stdout=subprocess.DEVNULL) as server:
            try:
                deadline = time.monotonic() + 10
                while not (key.exists() and key.stat().st_size >= 64):
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("benchmark server did not become ready")
                    time.sleep(0.05)
                args = [binary, "run", "-server-key", key, "-endpoints", ",".join(endpoints),
                        "-scenario", "resume", "-clients", str(PLAYERS), "-ramp", "1s",
                        "-duration", f"{SECONDS}s", "-rate", str(RATE), "-payload", "256",
                        "-disconnect-every", f"{DISCONNECT_EVERY}s", "-seed", "42", "-connect-timeout", "15s",
                        "-drain", "20s", "-json", report_path]
                return subprocess.run(args, env=env, timeout=100).returncode
            finally:
                server.terminate()
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


def check_delivery(report, rotating):
    expected = PLAYERS * RATE * SECONDS
    if not report["ok"] or report.get("first_error") or report["drain_timeouts"]:
        raise RuntimeError(f'benchmark failed: {report.get("first_error")}')
    if report["connected_players"] != PLAYERS or report["drained_players"] != PLAYERS:
        raise RuntimeError("player count mismatch")
    for name in ("upload", "echo"):
        side = report[name]
        if any(side[k] != expected for k in ("planned", "enqueued", "acked", "received", "unique")):
            raise RuntimeError(f"{name}: incomplete stream")
        if any(side[k] for k in ("gaps", "duplicates", "out_of_order", "invalid_content", "missing")):
            raise RuntimeError(f"{name}: invalid delivery")
    cuts = report["forced_disconnects"]
    if (cuts != PLAYERS * (SECONDS // DISCONNECT_EVERY)
            or report["client_stats"]["resume_successes"] < cuts
            or report["server_end"]["stats"]["resume_successes"] < cuts
            or report["detach_to_active"]["samples"] != cuts
            or report["detach_to_backlog_ack"]["samples"] != cuts
            or report["endpoint_rotations"] != (cuts if rotating else 0)):
        raise RuntimeError(f"recovery count mismatch; see the saved {report['config']['endpoints']} report")


def run_case(binary, output, profile, transport, parent_ns):
    # Never change a qdisc before verifying that unshare created a fresh namespace.
    if os.readlink("/proc/self/ns/net") == parent_ns or [n for _, n in socket.if_nameindex()] != ["lo"]:
        raise RuntimeError("expected a new network namespace with only loopback")
    subprocess.run(["ip", "link", "set", "dev", "lo", "up"], check=True)
    if profile == "netem":
        subprocess.run(["tc", "qdisc", "add", "dev", "lo", "root", "netem", *NETEM], check=True)
    before = qdisc()
    endpoints = list(ENDPOINTS.values()) if transport == "rotate" else [ENDPOINTS[transport]]
    path = output / f"{profile}-{transport}.json"
    try:
        status = run_clients(binary, endpoints, path)
    finally:
        after = qdisc()
        evidence = {"profile": profile, "transport": transport, "netem": NETEM if profile == "netem" else [],
                    "kernel": platform.release(), "arch": platform.machine(),
                    "iproute2": subprocess.check_output(["tc", "-V"], text=True).strip(),
                    "before": before, "after": after}
        path.with_suffix(".qdisc.json").write_text(json.dumps(evidence, indent=2) + "\n")
    if status:
        raise RuntimeError(f"wenetbench exited with {status}; see {path}")
    report = json.loads(path.read_text())
    check_delivery(report, transport == "rotate")
    drops = after.get("drops", 0) - before.get("drops", 0)
    if profile == "netem" and (after["kind"] != "netem" or after["packets"] <= before["packets"] or drops <= 0):
        raise RuntimeError("no measured netem traffic or drops")
    print(f'{profile} {transport}: {report["echo"]["unique"]} echoes, '
          f'{report["forced_disconnects"]} recoveries, {drops} qdisc drops, '
          f'recovery p99 {report["detach_to_active"]["p99_us"]} us', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path, help="new directory for per-case reports and qdisc evidence")
    parser.add_argument("--child", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.exit(1, "Linux network namespaces and tc netem are required\n")
    binary, output = args.binary.resolve(strict=True), args.output.resolve()
    if args.child:
        run_case(binary, output, *args.child)
        return
    # A separate namespace per case also isolates the kernel counters between runs.
    prefix = ["unshare", "--net"]
    if os.geteuid() != 0:
        prefix += ["--user", "--map-root-user"]
    subprocess.run([*prefix, "--", "true"], check=True)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("output directory must be empty so reports belong to this run")
    parent_ns = os.readlink("/proc/self/ns/net")
    errors = []
    for profile in ("control", "netem"):
        for transport in CASES:
            print(f"Running {profile} {transport}", flush=True)
            args = [*prefix, "--", sys.executable, __file__, binary, output,
                    "--child", profile, transport, parent_ns]
            if subprocess.run(args).returncode:
                errors.append(f"{profile}/{transport}")
    if errors:
        sys.exit("Failed cases: " + ", ".join(errors))


if __name__ == "__main__":
    main()
