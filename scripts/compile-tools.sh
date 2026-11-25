#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -f build/configloom.jar ]] || bash scripts/build.sh
mkdir -p build/test-classes
find src/test/java -name '*.java' -type f | LC_ALL=C sort > build/test.sources
javac --release 21 -cp build/configloom.jar -d build/test-classes @build/test.sources
