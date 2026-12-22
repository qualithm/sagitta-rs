"""Fail when fuzz/Cargo.lock pins a package at a version Cargo.lock does not have."""

import pathlib
import sys
import tomllib


def versions(lock: str) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for package in tomllib.loads(pathlib.Path(lock).read_text())["package"]:
        found.setdefault(package["name"], set()).add(package["version"])
    return found


workspace = versions("Cargo.lock")
behind = [
    f"{name} {', '.join(sorted(pinned))}: Cargo.lock has {', '.join(sorted(workspace[name]))}"
    for name, pinned in versions("fuzz/Cargo.lock").items()
    if name in workspace and not pinned <= workspace[name]
]
if behind:
    print("fuzz/Cargo.lock differs from Cargo.lock:", *behind, sep="\n  ")
    sys.exit("run `cargo update --manifest-path fuzz/Cargo.toml --precise <version> <package>`")
