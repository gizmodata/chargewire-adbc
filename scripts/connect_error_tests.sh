#!/usr/bin/env bash
# Run the Go tests of what a failed connection says, all of them and nothing
# else, and fail unless every one passed (none skipped, none missed). For CI on
# Windows, where the rest of the Go tests don't run.
set -euo pipefail
cd "$(dirname "$0")/../go"
names=$(sed -n 's/^func \(Test[A-Za-z0-9]*\)(.*/\1/p' chargewire/connect_errors_test.go chargewire/connect_advice_test.go | tr -d '\r')
wanted=$(wc -l <<<"$names" | tr -d ' ')
out=$(mktemp)
rc=0
go test -count=1 -v -run "^($(paste -s -d '|' - <<<"$names"))\$" ./chargewire/ >"$out" 2>&1 || rc=$?
cat "$out"
passed=$(grep -c '^--- PASS' "$out" || true)
rm -f "$out"
echo "$passed of $wanted connection error tests passed (go test: exit $rc)"
if [ "$rc" != 0 ] || [ -z "$names" ] || [ "$passed" != "$wanted" ]; then
  echo "::error::$passed of $wanted connection error tests passed (go test: exit $rc)"
  exit 1
fi
