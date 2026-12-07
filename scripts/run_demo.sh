#!/usr/bin/env bash
# Reproducible end-to-end scenario suite for the two-tier object catalog.
# Rebuilds the deterministic construction, runs both scheduling policies,
# the tombstone-retention trap, interruption/crash scenarios and the
# space/reserve decisions, then writes runs/report.txt + runs/report.json.
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -I run_demo.py "$@"
