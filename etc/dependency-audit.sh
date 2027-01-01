#!/bin/bash
#
# Dependency audit: run `cargo audit` on the root Cargo.lock and fail on what ACCEPTED below
# does not list.
#
# Usage: etc/dependency-audit.sh
#   Takes no arguments. Needs python3, cargo and cargo-audit; the version CI runs is
#   CARGO_AUDIT_VERSION in .github/workflows/dependency-audit.yaml:
#     cargo install cargo-audit --version <version> --locked
#   Needs the network: each run fetches the RustSec advisory database and the crates.io index.
#
# Fails on:
#   - an advisory of any kind but `unmaintained` (so an `unsound` one too) that ACCEPTED does
#     not list;
#   - a yanked version. It has no advisory id, so ACCEPTED cannot hold it: move the lock file;
#   - an ACCEPTED entry that matches nothing any more. The message prints the entry to delete;
#   - an audit that is incomplete: no report, a package missing from the index, a yanked CONTROL
#     package (below) that is not reported, or an ignore list in an audit.toml, which would hide
#     what it names.
# Prints `unmaintained` advisories and passes: most have no release to move to.
#
# cargo audit looks up registry packages only, so the crates carried in patches/ and vendor/ are
# outside this check.
#
# Runs in .github/workflows/dependency-audit.yaml, weekly and on a pull request that changes
# Cargo.lock. It is not a merge gate (.github/ACTIONS.md, "Dependency audit").

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# Accepted advisories, one entry per line: "<advisory id> <crate> <version> <reason>".
# An entry covers that crate version only, so a version change brings the advisory up again.
# The list is here and not in .cargo/audit.toml because every `cargo audit` started in the
# repository root reads that file, etc/transport-patches/advisories.py's included.
ACCEPTED=(
    "RUSTSEC-2025-0055 tracing-subscriber 0.2.25 no compatible release: reached only through ark-relations 0.5, which requires ^0.2"
    "RUSTSEC-2026-0253 lru 0.16.3 no compatible release: alloy-provider 1.8 requires ^0.16, as this workspace does"
    "RUSTSEC-2026-0387 crypto-bigint 0.5.5 no compatible release: reached only through elliptic-curve 0.13, which requires ^0.5"
)

# A yanked version of RustSec's own test package. It is added to the copy of the lock file that
# is audited, and the report must name it. Without it a skipped yanked check would pass: with
# --json, cargo audit 0.22 prints nothing when it cannot read the crates.io index.
CONTROL="rustsec-example-crate 0.0.0"

if [[ ! -f Cargo.lock ]]; then
    echo "dependency audit FAILED: Cargo.lock not found in $ROOT_DIR."
    exit 1
fi
if ! command -v cargo-audit >/dev/null; then
    echo "dependency audit FAILED: cargo-audit not found; the header of $0 says how to install it."
    exit 1
fi

OUT_DIR="$(mktemp -d)"
trap 'rm -rf "$OUT_DIR"' EXIT

{
    cat Cargo.lock
    printf '\n[[package]]\nname = "%s"\nversion = "%s"\n' "${CONTROL% *}" "${CONTROL#* }"
    printf 'source = "registry+https://github.com/rust-lang/crates.io-index"\n'
} >"$OUT_DIR/Cargo.lock"

# The exit status is 1 both for a finding and for an error, so the report decides and not the
# status.
status=0
cargo audit --json --color never --file "$OUT_DIR/Cargo.lock" \
    >"$OUT_DIR/report.json" 2>"$OUT_DIR/stderr" || status=$?

# A package it cannot find in the index is an `error:` line and nothing in the report.
if [[ ! -s "$OUT_DIR/report.json" ]] || grep -q '^error' "$OUT_DIR/stderr"; then
    head -n 20 "$OUT_DIR/stderr"
    echo "dependency audit FAILED: cargo audit did not complete (exit status $status)."
    exit 1
fi

# `${ACCEPTED[@]+...}`: bash 3.2 takes an empty array for an unset variable under `set -u`.
python3 -B -I - "$OUT_DIR/report.json" "$CONTROL" ${ACCEPTED[@]+"${ACCEPTED[@]}"} <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as file:
    report = json.load(file)

control = sys.argv[2]
accepted = {}
for entry in sys.argv[3:]:
    advisory, crate, version, _reason = entry.split(None, 3)
    accepted[advisory, crate, version] = entry

found = [("advisory", item) for item in report["vulnerabilities"]["list"]]
for kind, items in report["warnings"].items():
    found += [(kind, item) for item in items]

failures, matched, control_found = [], set(), False
for kind, item in found:
    package, advisory = item["package"], item["advisory"] or {}
    key = (advisory.get("id"), package["name"], package["version"])
    name = f"{package['name']} {package['version']}"
    if kind == "yanked" and name == control:
        control_found = True
        continue
    line = f"{kind}: {name}"
    if advisory:
        line += f", {advisory['id']}: {advisory['title']}"
    if kind == "unmaintained":
        print(line)
    elif key in accepted:
        matched.add(key)
        print(f"accepted: {accepted[key]}")
    else:
        failures.append(line)

if not control_found:
    failures.append(f"the yanked check did not run: {control} is not in the report")
for key, entry in accepted.items():
    if key not in matched:
        failures.append("stale entry, delete this line from ACCEPTED in "
                        f'etc/dependency-audit.sh: "{entry}"')
for advisory in report["settings"]["ignore"]:
    failures.append(f"{advisory} is ignored by an audit.toml; list it in ACCEPTED instead")

if failures:
    print("\ndependency audit FAILED:")
    for failure in failures:
        print(f"  {failure}")
    sys.exit(1)
print(f"\ndependency audit passed: {len(matched)} accepted, nothing else to act on")
PY
