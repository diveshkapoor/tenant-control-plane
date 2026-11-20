#!/usr/bin/env bash
# Every quality gate, in one place, in the order that fails fastest first.
# `make verify` runs this inside the test container; `make dev-verify` runs it
# against the local venv.
set -Eeuo pipefail

cd "$(dirname "$0")/.."

# Prefer the local venv when one exists so this script works either way.
if [[ -x .venv/bin/python ]]; then
  PY=.venv/bin/python
else
  PY=python
fi

failed=()

gate() {
  local name="$1"
  shift
  echo ""
  echo "=============================================================="
  echo "  $name"
  echo "=============================================================="
  if "$@"; then
    echo "-- $name: PASS"
  else
    echo "-- $name: FAIL"
    failed+=("$name")
  fi
}

# 1. Formatter. Checked, not applied: CI must fail on unformatted code.
gate "format (ruff format --check)" "$PY" -m ruff format --check .

# 2. Linter.
gate "lint (ruff check)" "$PY" -m ruff check .

# 3. Static analysis / type checking.
gate "types (mypy --strict)" "$PY" -m mypy

# 4. Security scanners. Bandit reads the code; pip-audit reads the installed
#    dependency tree against the Python advisory database.
#
#    --skip-editable skips this project's own distribution, which is installed
#    editable and is not on PyPI, so there is nothing to look it up against.
#
#    --strict is deliberately NOT passed. It means "fail if any dependency was
#    skipped", which would fail on our own package forever. Dropping it loses
#    only that signal: pip-audit still exits non-zero whenever it finds an
#    actual vulnerability, which is what this gate is for.
gate "security (bandit)" "$PY" -m bandit --configfile pyproject.toml --recursive src scripts --quiet
gate "security (pip-audit)" "$PY" -m pip_audit --skip-editable --progress-spinner off

# 5. The test suite, with coverage.
gate "tests (pytest)" "$PY" -m pytest --cov --cov-report=term-missing --cov-fail-under=90

echo ""
echo "=============================================================="
if (( ${#failed[@]} )); then
  echo "  QUALITY GATES FAILED: ${failed[*]}"
  echo "=============================================================="
  exit 1
fi
echo "  ALL QUALITY GATES PASSED"
echo "=============================================================="
