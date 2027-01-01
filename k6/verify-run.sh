#!/usr/bin/env bash
# Verifies one k6 run: inbox, detection consumption, lag, alerts, DLTs.
# Usage: k6/verify-run.sh k6/results/<runId>.json
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULT="${1:?usage: verify-run.sh k6/results/<runId>.json}"
export COMPOSE_FILE="${COMPOSE_FILE:-$ROOT/deploy/docker-compose.services.yml}"
GROUP="rpe-payment-consumer"

# Reuses psql_q, dlt_sum, record, expect and once
source "$ROOT/synthetic-e2e/assert_e2e.sh"

# field <name>: prints one value from the k6 result file
field() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$RESULT" "$1"; }

# total_lag: committed lag of the detection consumer group
total_lag() {
  docker compose exec -T redpanda rpk group describe "$GROUP" | awk '$1 == "TOTAL-LAG" {print $2}'
}

# processed: events counted by the detection gate for this run
processed() {
  docker compose exec -T redis redis-cli eval \
    "local s=0 for i=0,tonumber(ARGV[2])-1 do s=s+tonumber(redis.call('HGET','stats:acct-'..ARGV[1]..'-'..i,'count') or 0) end return s" \
    0 "$RUN" "$ACCOUNTS" | tr -d '[:space:]'
}

# poll <id> <desc> <expected> <function>: retries until match or TIMEOUT
poll() {
  local deadline=$((SECONDS + TIMEOUT)) got=""
  while :; do
    got="$("$4" || true)"
    [[ "$got" == "$3" ]] && { record "$1" "$2" 0 ""; return; }
    (( SECONDS >= deadline )) && break
    sleep 2
  done
  record "$1" "$2" 1 "expected $3, got ${got:-<empty>}"
}

# verify: runs every check, non-zero exit on any failure
verify() {
  RUN="$(field runId)" && ACCOUNTS="$(field accounts)" || exit 2
  local n; n="$(field acceptedUnique)" || exit 2
  [[ "$RUN" =~ ^[A-Za-z0-9]+$ ]] || { echo "runId must be alphanumeric"; exit 2; }  # used in SQL
  (( n > 0 )) || { echo "no accepted events in $RESULT"; exit 2; }

  local rows="SELECT count(*) FROM ingest.inbox WHERE event_id LIKE '$RUN-%'"
  local alerts="SELECT count(*) FROM alert.processed_alerts WHERE account_id LIKE 'acct-$RUN-%'"
  local outbox="SELECT count(*) FROM detection.outbox WHERE account_id LIKE 'acct-$RUN-%'"

  echo "== run=$RUN accepted=$n"
  local k6rc=1
  [[ "$(field droppedIterations)" == "0" && "$(field failedRate)" == "0" ]] && k6rc=0
  record K1 "k6: no failures or dropped iterations" "$k6rc" "see $RESULT"

  expect V1 "inbox: all events PUBLISHED" "$rows AND status='PUBLISHED'" "$n"
  once   V2 "inbox: no extra or PENDING rows" "$rows" "$n"
  poll   V3 "detection: every event processed" "$n" processed
  poll   V4 "detection: consumer lag is 0" 0 total_lag

  sleep "$SETTLE"   # lets any late alert or DLT record land
  once V5 "no detection alerts queued" "$outbox" 0
  once V6 "no alerts persisted" "$alerts" 0

  local d s rc
  for d in payment.events.DLT payment.alerts.DLT payment.alerts.triage.DLT; do
    s="$(dlt_sum "$d")"; rc=1; [[ "$s" == "0" ]] && rc=0
    record DLT "$d empty" "$rc" "expected 0, got ${s:-<empty>}"
  done

  echo "== RESULT: PASS=$PASS FAIL=$FAIL"
  (( FAIL == 0 ))
}

verify
