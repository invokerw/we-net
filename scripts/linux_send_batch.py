"""Compare immediate Send, grouped Send and SendBatch on a Linux TCP loopback."""

import argparse
from collections import Counter
import itertools
import json
import os
from pathlib import Path
import re
import select
import signal
import statistics
import subprocess
import tempfile


PLAYERS, RATE = 8, 80
# (upload burst, maximum messages in one API call). Echoes always use Send.
CASES = {"single": (1, 1), "grouped-single": (16, 1), "batch16": (16, 16)}


def syscall_counts(path):
    calls, errors = {}, {}
    for line in path.read_text().splitlines():
        parts = line.split()
        if parts and parts[0].isdigit():
            calls[parts[-1]] = int(parts[0])
            if len(parts) == 3:
                errors[parts[-1]] = int(parts[1])
    total, failed = calls.pop("total"), errors.pop("total", 0)
    if not total or total != sum(calls.values()) or failed != sum(errors.values()):
        raise ValueError(f"incomplete strace summary in {path}")
    return {"total": total, "calls": calls, "errors": errors}


def measure(binary, case, traced, seconds, env):
    burst, batch = CASES[case]
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        key, report = tmp / "bench.pub", tmp / "report.json"

        def command(side, args):
            trace = ["strace", "-f", "-qq", "-c", "-U", "calls,errors,name", "-o", tmp / side]
            return (trace if traced else []) + [binary] + args

        serve = command("server", ["serve", "-listen", "tcp://127.0.0.1:0", "-public-key-out", key])
        with subprocess.Popen(serve, env=env, stdout=subprocess.PIPE, text=True,
                              start_new_session=True) as server:
            try:
                if not select.select([server.stdout], [], [], 10)[0]:
                    raise TimeoutError("server did not announce an endpoint")
                line = server.stdout.readline()
                ready = re.match(r"listening \[(tcp://127\.0\.0\.1:\d+)\]", line)
                if not ready:
                    raise RuntimeError(f"server did not bind: {line!r}")
                pid = server.pid
                if traced:
                    # Signal the Go server so the tracer can finish its summary.
                    children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
                    pid, = [int(c) for c in children if Path(f"/proc/{c}/exe").resolve() == binary]
                run = command("client", ["run", "-endpoints", ready[1], "-server-key", key,
                              "-scenario", "echo", "-clients", str(PLAYERS), "-rate", str(RATE),
                              "-duration", f"{seconds}s", "-ramp", "0s", "-drain", "15s",
                              "-payload", "64", "-pattern", "random", "-compression", "none",
                              "-seed", "42", "-upload-burst", str(burst), "-batch", str(batch),
                              "-echo-batch", "1", "-json", report])
                with subprocess.Popen(run, env=env, start_new_session=True) as client:
                    try:
                        if client.wait(timeout=seconds + 45):
                            raise RuntimeError(f"{case} client failed")
                    finally:
                        if client.poll() is None:
                            os.killpg(client.pid, signal.SIGKILL)
                os.kill(pid, signal.SIGTERM)
                if server.wait(timeout=10):
                    raise RuntimeError(f"{case} server failed")
            finally:
                if server.poll() is None:
                    os.killpg(server.pid, signal.SIGKILL)

        data = json.loads(report.read_text())
        expected = PLAYERS * RATE * seconds
        if (not data["ok"] or data["drained_players"] != PLAYERS or
                data["planned_to_echo"]["samples"] != expected or
                any(data[side]["unique"] != expected for side in ("upload", "echo"))):
            raise ValueError(f"incomplete {case}: {data.get('first_error')}")
        row = {k: data[k] for k in ("ok", "run_id", "config", "client_build", "drained_players",
                                    "upload", "echo", "planned_to_echo")}
        row["server_build"] = data["server_start"]["build"]
        if traced:
            row["syscalls"] = {side: syscall_counts(tmp / side) for side in ("client", "server")}
        return row


def run(args):
    if args.rounds < 1 or args.seconds < 1:
        raise ValueError("rounds and seconds must be positive integers")
    binary = args.binary.resolve(strict=True)
    env = {**os.environ, "LC_ALL": "C", "GOMAXPROCS": "2"}
    version = subprocess.check_output(["strace", "-V"], env=env, text=True).splitlines()[0]
    orders = list(itertools.permutations(CASES))
    with args.output.open("x") as output:
        for case in CASES:
            measure(binary, case, False, 1, env)
        for i in range(args.rounds):
            order = orders[i % len(orders)]
            for traced in ((False, True) if i % 2 == 0 else (True, False)):
                for position, case in enumerate(order, 1):
                    collector = "strace" if traced else "native"
                    print(f"Round {i + 1} {collector} {case}", flush=True)
                    row = measure(binary, case, traced, args.seconds, env)
                    row.update(round=i + 1, position=position, case=case, collector=collector)
                    if traced:
                        row["strace_version"] = version
                    output.write(json.dumps(row, separators=(",", ":")) + "\n")
                    output.flush()
    summarize(args.output)


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]

    rounds = {row["round"] for row in rows}
    pairs = Counter((r["round"], r["case"], r["collector"]) for r in rows)
    expected = itertools.product(rounds, CASES, ("native", "strace"))
    if not rounds or pairs != Counter(expected):
        raise ValueError("each round needs one native and one traced run per case")

    def spread(values):
        return f"{statistics.median(values):.3f} [{min(values):.3f}, {max(values):.3f}]"

    print("case | all syscalls/message | read+write/message | planned-to-echo p99 (ms)")
    for case in CASES:
        calls, rw, latency = [], [], []
        for row in rows:
            if row["case"] != case:
                continue
            if row["collector"] == "native":
                latency.append(row["planned_to_echo"]["p99_us"] / 1000)
                continue
            n = row["upload"]["unique"] + row["echo"]["unique"]
            sides = row["syscalls"].values()
            calls.append(sum(side["total"] for side in sides) / n)
            rw.append(sum(side["calls"].get(k, 0) for side in sides for k in ("read", "write")) / n)
        print(f"{case} | {spread(calls)} | {spread(rw)} | {spread(latency)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run_args = sub.add_parser("run", help="measure on Linux with strace in PATH")
    run_args.add_argument("binary", type=Path)
    run_args.add_argument("output", type=Path, help="new JSONL file")
    run_args.add_argument("--rounds", type=int, default=6)
    run_args.add_argument("--seconds", type=int, default=8)
    sub.add_parser("summary", help="summarize an existing JSONL file").add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        run(args)
    else:
        summarize(args.output)


if __name__ == "__main__":
    main()
