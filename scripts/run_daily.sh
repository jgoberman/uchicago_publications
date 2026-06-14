#!/bin/bash
# Daily-run entrypoint invoked by launchd.
# Activates the project venv and runs the pipeline. Exit codes propagate to
# launchd, which will surface non-zero exits in its stderr log path (see plist).

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

VENV_PY="$PROJECT_DIR/.venv/bin/python"
PY="${VENV_PY:-python3}"
if [ ! -x "$VENV_PY" ]; then
    PY="python3"
fi

exec "$PY" main.py run
