"""Check project package dependencies from the module root (design section 2)."""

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
        if name == "session":
            forbidden = True
        elif name.split("/")[0] == "transport":
            forbidden = dep.split("/")[0] in {"session", "server", "client"}
        elif name in {"internal/protocol/secure", "internal/protocol/wire"}:
            forbidden = dep != "session"
        elif name == "internal/protocol" or name.startswith("internal/protocol/"):
            forbidden = dep.startswith(("transport/tcp", "transport/ws", "transport/kcp", "transport/drivers"))
        else:
            forbidden = False
        if forbidden:
            violations.append(f"{name} depends on {dep}")

if violations:
    sys.exit("\n".join(violations))
