#!/bin/sh
# Author: Han Yan (hy3512)
# Date: 2026-11-16
# LLM assistance: see Final Design Document
# Description: Launch one fresh RepCRec simulation from an optional input file or stdin.
# Inputs: optional UTF-8 schedule filename ($1), or commands read from standard input.
# Outputs: simulation events on stdout, diagnostics on stderr, and the simulator exit status.
# Side effects: executes src/main.py (which spawns and joins ten local site processes).
set -eu
project_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -x "$project_dir/.venv/bin/python" ]; then
    exec "$project_dir/.venv/bin/python" -u "$project_dir/src/main.py" "$@"
fi
exec python3 -u "$project_dir/src/main.py" "$@"
