#!/usr/bin/env bash
# End-to-end demo / smoke test against a running stack.
#   docker compose up --build        -> API on :8080 (default)
#   API=http://localhost:8000 bash scripts/demo.sh   -> local run
set -u
API="${API:-http://localhost:8080}"
T=1796025600 # 2026-11-30T08:00:00Z — switchover instant baked into the fixtures

pass=0; fail=0
expect() { # expect <name> <jq-filter-that-must-yield-true> <url> [curl-args...]
  local name="$1" filter="$2" url="$3"; shift 3
  local out
  out=$(curl -s "$@" "$url")
  if echo "$out" | jq -e "$filter" >/dev/null 2>&1; then
    pass=$((pass+1)); printf 'PASS  %s\n' "$name"
  else
    fail=$((fail+1)); printf 'FAIL  %s\n      %s\n' "$name" "$out"
  fi
}

echo "== sanity =="
expect "healthz"            '.status=="ok"'            "$API/healthz"
expect "config shows T"     '.switchover=='$T          "$API/config"

echo "== A. cross-shard (T-600 .. T+600) =="
expect "total 470, 2 resets, both shards" \
  '.total==470 and .resets==2 and (.shards_queried|sort)==["new","old"] and .baseline.shard=="old"' \
  "$API/query?start=$((T-600))&end=$((T+600))"

echo "== B. old-side only (T-1800 .. T-60) =="
expect "total 560, only old shard queried" \
  '.total==560 and .shards_queried==["old"]' \
  "$API/query?start=$((T-1800))&end=$((T-60))"

echo "== C. new-side only (T+60 .. T+3600) =="
expect "total 1060, only new shard queried" \
  '.total==1060 and .shards_queried==["new"] and .baseline.shard=="new"' \
  "$API/query?start=$((T+60))&end=$((T+3600))"

echo "== C2. RFC3339 timestamps + label matchers =="
expect "same 1060 via RFC3339 + labels" \
  '.total==1060' \
  "$API/query?start=2026-11-30T08:01:00Z&end=2026-11-30T09:00:00Z&labels=job%3D%22gateway%22%2Cinstance%3D%22gw-1%22"

echo "== D/E. data-dependent errors =="
expect "missing baseline -> 422 missing_baseline" \
  '.error=="missing_baseline"' \
  "$API/query?start=$((T+1200))&end=$((T+1500))"
expect "empty window -> 422 no_samples_in_window" \
  '.error=="no_samples_in_window"' \
  "$API/query?start=$((T+700))&end=$((T+800))"

echo "== F. switchover hot-update =="
curl -s -X PUT "$API/config/switchover" -H 'Content-Type: application/json' \
  -d "{\"switchover\": $((T+1800))}" >/dev/null
expect "same range as A now old-only, total 260" \
  '.total==260 and .shards_queried==["old"] and .switchover=='$((T+1800)) \
  "$API/query?start=$((T-600))&end=$((T+600))"
curl -s -X PUT "$API/config/switchover" -H 'Content-Type: application/json' \
  -d "{\"switchover\": $T}" >/dev/null
expect "restored -> total 470 again" \
  '.total==470' "$API/query?start=$((T-600))&end=$((T+600))"

echo "== invalid input =="
expect "bad timestamp -> 400 invalid_request" \
  '.error=="invalid_request"' "$API/query?start=abc&end=123"
expect "end<=start -> 400 invalid_request" \
  '.error=="invalid_request"' "$API/query?start=$((T+100))&end=$((T-100))"

echo
echo "Offline-shard checks (manual):"
echo "  docker compose stop prom-old   # then C still succeeds, A -> 502 shard_unavailable"
echo "  docker compose stop prom-new   # then B still succeeds, A -> 502 shard_unavailable"
echo
echo "passed=$pass failed=$fail"
[ "$fail" -eq 0 ]
