"""Run the two M4 workloads on loopback with fresh client and server processes."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


def measure(binary, output, scenario):
    env = {**os.environ, "GOMAXPROCS": "4"}
    with tempfile.TemporaryDirectory() as tmp:
        key = Path(tmp) / "bench.pub"
        args = [binary, "serve", "-listen", "tcp://127.0.0.1:0", "-public-key-out", key,
                "-max-conns-per-ip", "2048", "-max-handshakes-per-ip", "64"]
        with subprocess.Popen(args, env=env, stdout=subprocess.PIPE, text=True) as server:
            try:
                ready = server.stdout.readline().strip()
                endpoint = re.match(r"listening \[(tcp://127\.0\.0\.1:\d+)\]", ready)
                if not endpoint:
                    raise RuntimeError(f"benchmark server failed to bind: {ready}")
                path = output / (scenario + ".json")
                args = [binary, "run", "-server-key", key, "-endpoints", endpoint[1],
                        "-scenario", scenario, "-clients", "1000", "-rate", "20",
                        "-ramp", "10s", "-duration", "60s", "-drain", "30s", "-batch", "1",
                        "-payload", "256", "-pattern", "random", "-compression", "none",
                        "-seed", "42", "-json", path]
                if scenario == "slow":
                    args += ["-recv-slots", "8", "-slow-pause", "2s"]
                print(f"Running {scenario} on {endpoint[1]}", flush=True)
                subprocess.run(args, env=env, timeout=180, check=True)
                report = json.loads(path.read_text())
                if not report["ok"] or report["drained_players"] != 1000:
                    raise RuntimeError(f"incomplete baseline: {path}")
                if scenario == "slow" and report["paused_players_with_queued_data"] != 1000:
                    raise RuntimeError(f"consumer queues did not fill for all players: {path}")
                print(f'{scenario}: {report["echo"]["unique"]} echoes, '
                      f'p99 {report["planned_to_echo"]["p99_us"]} us', flush=True)
            finally:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="built wenetbench executable")
    parser.add_argument("output", type=Path, help="directory for echo.json and slow.json")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    for scenario in ("echo", "slow"):
        measure(args.binary.resolve(), args.output, scenario)


if __name__ == "__main__":
    main()
