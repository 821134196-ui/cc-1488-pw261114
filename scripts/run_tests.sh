#!/usr/bin/env bash
# Run the objectcatalog unit/integration tests with the isolated interpreter.
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -I -m unittest discover -s tests -p 'test_*.py' "$@"
