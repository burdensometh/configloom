#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/compile-tools.sh
exec java -ea -cp build/configloom.jar:build/test-classes configloom.ConfigLoomTest "$@"
