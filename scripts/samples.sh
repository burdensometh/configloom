#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 1 ]] || { echo "Usage: bash scripts/samples.sh NEW_DIRECTORY" >&2; exit 2; }
bash scripts/compile-tools.sh
exec java -cp build/configloom.jar:build/test-classes configloom.Fixtures "$1"
