#!/usr/bin/env bash
set -uo pipefail

failed=0

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "== Bug Hunt Agent =="
echo "repo: $ROOT"
echo

echo "== git status =="
git status --short || true
echo

echo "== changed files =="
git diff --name-only || true
echo

run() {
  local name="$1"; shift
  echo "== $name =="
  if "$@"; then
    echo "[OK] $name"
  else
    echo "[FAIL] $name"
    failed=1
  fi
  echo
}

run "rust fmt check" cargo fmt --all -- --check
run "rust tests (workspace)" cargo test --workspace
run "rust clippy (workspace)" cargo clippy --workspace --all-targets -- -D warnings
run "ios target check" cargo check --workspace --target aarch64-apple-ios

echo "== quick static scans =="
grep -RIn "TODO\|FIXME\|unwrap()\|expect(" crates/rustgram-core/src | head -40 || true
echo
echo "== done =="
exit "$failed"
