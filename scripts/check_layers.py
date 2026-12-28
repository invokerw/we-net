"""Check project package dependencies from the module root."""

import subprocess
import sys


def go(*args):
    return subprocess.check_output(["go", *args], text=True).strip()


module = go("list", "-m") + "/"
packages = go("list", "-f", '{{.ImportPath}} {{join .Deps " "}}', "./...")
violations = []
for line in packages.splitlines():
    package, *deps = line.split()
    name = package.removeprefix(module)
    for dep in (path.removeprefix(module) for path in deps if path.startswith(module)):
        if name in {"session", "internal/codec"}:
            forbidden = dep != "proto"
        elif name == "internal/reliable":
            forbidden = dep not in {"internal/codec", "proto"}
        elif name == "proto":
            forbidden = True
        elif name.split("/")[0] == "transport":
            forbidden = dep.split("/")[0] in {"session", "server", "client"}
        elif name == "internal/protocol/secure":
            forbidden = dep not in {"session", "proto"}
        elif name in {"internal/session", "internal/protocol"} or name.startswith("internal/protocol/"):
            forbidden = dep.startswith(("transport/tcp", "transport/ws", "transport/kcp", "transport/drivers"))
        else:
            forbidden = False
        if forbidden:
            violations.append(f"{name} depends on {dep}")

if violations:
    sys.exit("\n".join(violations))
