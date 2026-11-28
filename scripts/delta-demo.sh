#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/compile-tools.sh
work=$(mktemp -d)
cleanup() {
  if [[ -n "${pid:-}" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
cat > "$work/broker.properties" <<EOF
listen.host=127.0.0.1
listen.port=0
data.dir=$work/store
contexts.east=prod/api,prod/worker
contexts.west=prod/api
EOF
java -jar build/configloom.jar "$work/broker.properties" > "$work/authority.log" 2>&1 &
pid=$!
read_uri() {
  local logfile=$1
  for (( step=0; step<200; step++ )); do
    local uri
    uri=$(sed -n 's/^CONFIGLOOM[_A-Z]*_READY uri=\([^ ]*\) .*/\1/p' "$logfile")
    if [[ -n "$uri" ]]; then printf '%s\n' "$uri"; return; fi
    sleep 0.05
  done
  cat "$logfile" >&2
  return 1
}
authority=$(read_uri "$work/authority.log")
cat "$work/authority.log"
java -cp build/configloom.jar:build/test-classes configloom.DeltaDemo "$authority" "$work"
