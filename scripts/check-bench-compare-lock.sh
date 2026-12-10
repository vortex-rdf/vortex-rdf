#!/usr/bin/env bash
# Checks bench-compare/Cargo.lock without building anything. No pull request
# build compiles bench-compare/: scripts/refresh.sh, the dashboard refresh on
# main, is its only build, so a lock that cannot compile would surface there,
# after it merged. Two checks:
#   - the lock still resolves `--locked` against core's dependencies;
#   - every crate that depends on prettyplease resolves to prettyplease's own
#     syn. prettyplease::unparse takes a syn::File, so its caller has to build
#     that File with the same syn, a tie cargo does not know about: bindgen
#     0.73 accepts syn >=2,<4 and prettyplease >=0.2.7,<0.4, and a targeted
#     `cargo update -p <crate> --precise <version>` can lock bindgen's syn to
#     2 beside prettyplease 0.3, which takes syn 3, as Renovate's serde_json
#     update did in fab4bda. bindgen then fails to compile, and the dashboard
#     with it.
#
# Prints one line per crate whose syn is not its prettyplease's and exits 1 if
# there is any. Run directly (`scripts/check-bench-compare-lock.sh`) or through
# scripts/ci-check.sh. Needs cargo and python3.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

metadata=$(cargo metadata --locked --manifest-path bench-compare/Cargo.toml --format-version 1)

python3 -c '
import json, sys

meta = json.load(sys.stdin)
packages = {p["id"]: p for p in meta["packages"]}
nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}

def label(pkg):
    return packages[pkg]["name"] + " " + packages[pkg]["version"]

def labels(pkgs):
    return ", ".join(sorted(map(label, pkgs)))

def spec(pkg):
    return packages[pkg]["name"] + "@" + packages[pkg]["version"]

def deps_named(pkg, name):
    return {d["pkg"] for d in nodes[pkg]["deps"] if packages[d["pkg"]]["name"] == name}

failed = False
for pkg in nodes:
    ours = deps_named(pkg, "syn")
    for printer in deps_named(pkg, "prettyplease"):
        theirs = deps_named(printer, "syn")
        if ours and not ours & theirs:
            failed = True
            print(
                f"bench-compare/Cargo.lock: {label(pkg)} builds on {labels(ours)}, "
                f"but its {label(printer)} takes {labels(theirs)}; lock a prettyplease "
                f"on the same syn: cargo update --manifest-path bench-compare/Cargo.toml "
                f"-p {spec(printer)} --precise <version>"
            )
sys.exit(1 if failed else 0)
' <<<"$metadata"
