#!/usr/bin/env bash
# RPE Synthetic E2E v1 — run order matches the agreed matrix:
#   0 preflight -> 1 clean -> 2 velocity -> 3 zscore -> 4 geo -> 5 precedence -> 6a/6b idempotency
#
# BROKER PORT: docker-compose.yml maps redpanda external listener to 19092, not 9092.
set -euo pipefail
cd "$(dirname "$0")"

python3 generate_fixtures.py >/dev/null

BROKER="${BROKER:-localhost:19092}"
DET_URL="${DET_URL:-http://localhost:8080}"
RELAY_URL="${RELAY_URL:-http://localhost:8082}"
ALERT_URL="${ALERT_URL:-http://localhost:8083}"
TRIAGE_URL="${TRIAGE_URL:-http://localhost:8081}"
INGEST_URL="${INGEST_URL:-http://localhost:8084}"
INGEST_SECRET="${INGEST_SECRET:-whsec_dev}"   # must match RAZORPAY_WEBHOOK_SECRET of the running ingest

produce() {   # $1 = topic, $2 = file
  docker compose exec -T redpanda rpk topic produce "$1" \
    -f '%k:%v\n' < "$2"
}

geo_event() {   # $1 acct, $2 eventId, $3 lat, $4 lon, $5 timestamp
  printf '%s:{"eventId":"%s","accountId":"%s","amount":50.00,' "$1" "$2" "$1"
  printf '"lat":%s,"lon":%s,"timestamp":"%s","schemaVersion":"1"}\n' \
    "$3" "$4" "$5"
}

section() { echo; echo "=== $1 ==="; }

must_get() {
  local url="$1" label="$2"
  shift 2

  if curl -fsS --connect-timeout 3 --max-time 5 \
    "$@" "$url" >/dev/null; then
    echo "OK   $label"
  else
    echo "FAIL $label" >&2
    exit 1
  fi
}

# Signed webhook POST to ingest; aborts the run on an unexpected HTTP status.
webhook() {   # $1 label, $2 event id, $3 body, $4 expected HTTP code, $5 optional signature override
  local sig="${5:-$(printf '%s' "$3" | openssl dgst -sha256 -hmac "$INGEST_SECRET" | awk '{print $NF}')}"
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' --connect-timeout 3 --max-time 10 \
    -X POST "$INGEST_URL/webhooks/razorpay" -H 'Content-Type: application/json' \
    -H "X-Razorpay-Signature: $sig" -H "x-razorpay-event-id: $2" --data-binary "$3")
  if [[ "$code" == "$4" ]]; then echo "OK   $1 -> $code"; else echo "FAIL $1 -> $code (expected $4)" >&2; exit 1; fi
}

capture_body() {   # $1 payment id, $2 notes JSON; created_at = now (staleness gate is 15m)
  printf '{"event":"payment.captured","created_at":%s,' "$(date +%s)"
  printf '"payload":{"payment":{"entity":{"id":"%s","amount":50000,' "$1"
  printf '"currency":"INR","notes":%s}}}}' "$2"
}

# ---------------------------------------------------------------------------
# 0. PRE-FLIGHT
# ---------------------------------------------------------------------------
section "0. Pre-flight: liveness/readiness (public, no token)"
for url in "$DET_URL" "$RELAY_URL" "$ALERT_URL"; do
  must_get "$url/actuator/health/liveness"  "$url liveness"
  must_get "$url/actuator/health/readiness" "$url readiness"
done

if [[ "${TRIAGE:-0}" == "1" ]]; then
  must_get "$TRIAGE_URL/actuator/health/liveness"  "$TRIAGE_URL liveness"
  must_get "$TRIAGE_URL/actuator/health/readiness" "$TRIAGE_URL readiness"
fi

section "0. Pre-flight: mint scrape token + protected health (per postman/README.md)"
# no-op if keys already exist
if [[ ! -s ../deploy/oauth/keys/private.pem ||
      ! -s ../deploy/oauth/public/jwks.json ]]; then
  echo "FAIL lab JWKS missing; generate keys before starting services" >&2
  exit 1
fi
export RPE_SCRAPE_JWT
RPE_SCRAPE_JWT="$(bash ../deploy/oauth/mint-jwt.sh --ttl 3600)"
must_get "$DET_URL/actuator/health" "detection protected health" \
  -H "Authorization: Bearer $RPE_SCRAPE_JWT"

section "0. Pre-flight: DLT depth baseline (expect 0 on all three)"
for dlt in payment.events.DLT payment.alerts.DLT payment.alerts.triage.DLT; do
  n=$(docker compose exec -T redpanda rpk topic describe "$dlt" -p 2>/dev/null \
      | awk 'NR > 1 {sum += $6} END {print sum+0}')
  printf '  %s high-watermark sum: %s   (expect 0 before this run;' "$dlt" "$n"
  printf ' non-zero = pre-existing poison, investigate before proceeding)\n'
done

if [[ "${NON_INTERACTIVE:-0}" != "1" ]]; then
  section "0. Pre-flight: outbox/processed_alerts baseline counts"
  echo "Run manually against your DB (see assertions.md for full queries):"
  read -r -p "Baseline reviewed — press enter to continue, or Ctrl-C to abort... " _
fi

# ---------------------------------------------------------------------------
# 1. CLEAN BASELINE
# ---------------------------------------------------------------------------
section "1. Clean baseline (4 accounts x 3 events) — expect ZERO alerts, ZERO new DB rows"
produce payment.events events/01_clean.jsonl

# ---------------------------------------------------------------------------
# 2. VELOCITY BOUNDARY
# ---------------------------------------------------------------------------
section "2. Velocity boundary (101 events, 1 account) — expect exactly 1 alert, eventId=velocity-101"
produce payment.events events/02_velocity_boundary.jsonl

# ---------------------------------------------------------------------------
# 3. Z-SCORE
# ---------------------------------------------------------------------------
section "3. Z-score (30 baseline + 1 outlier) — expect exactly 1 alert, eventId=zscore-outlier-01"
produce payment.events events/03_zscore.jsonl

# ---------------------------------------------------------------------------
# 4. GEO — staged produce, real wall-clock delay controls the speed calculation.
#    brokerIngestMs uses ConsumerRecord.timestamp(), not the payload timestamp field,
#    so the delay must be a genuine sleep between producer invocations, not a JSON field edit.
# ---------------------------------------------------------------------------
section "4a. Geo — BELOW threshold (small hop, 5s gap) — expect NO alert"
GEO_BELOW_ACCT="acct-geo-below-01"
geo_event "$GEO_BELOW_ACCT" geo-below-seed 37.7749 -122.4194 2026-09-13T12:00:00Z \
  | docker compose exec -T redpanda rpk topic produce payment.events \
      -f '%k:%v\n'
sleep 5 # ~0.3km from the seed point — 0.3km / (5s/3600) = ~216 km/h, well under the 900 km/h threshold.
geo_event "$GEO_BELOW_ACCT" geo-below-second 37.7776 -122.4194 2026-09-13T12:00:05Z \
  | docker compose exec -T redpanda rpk topic produce payment.events \
      -f '%k:%v\n'

section "4b. Geo — ABOVE threshold (SF -> NYC, 5s gap) — expect exactly 1 alert"
GEO_ABOVE_ACCT="acct-geo-above-01"
geo_event "$GEO_ABOVE_ACCT" geo-above-seed 37.7749 -122.4194 2026-09-13T12:00:00Z \
  | docker compose exec -T redpanda rpk topic produce payment.events \
      -f '%k:%v\n'
sleep 5 # ~4130km (SF -> NYC) / (5s/3600) ~= 2,973,600 km/h — orders of magnitude over 900 km/h.
geo_event "$GEO_ABOVE_ACCT" geo-above-second 40.7128 -74.0060 2026-09-13T12:00:05Z \
  | docker compose exec -T redpanda rpk topic produce payment.events \
      -f '%k:%v\n'

# ---------------------------------------------------------------------------
# 5. PRECEDENCE
# ---------------------------------------------------------------------------
section "5. Precedence (100 filler + 1 dual-trigger event) — expect 1 alert, ruleName=velocity (NOT zscore)"
produce payment.events events/05_precedence.jsonl

# ---------------------------------------------------------------------------
# 6a. IDEMPOTENCY — gate-level dedup (Redis SET NX EX 300)
# ---------------------------------------------------------------------------
section "6a. Duplicate payment event (same eventId sent twice, <300s apart) — expect exactly 1 alert"
produce payment.events events/06a_dedup_event.jsonl

# ---------------------------------------------------------------------------
# 6b. IDEMPOTENCY — alert-service-level dedup (processed_alerts ON CONFLICT DO NOTHING).
#     Bypasses detection entirely: publishes the same AlertMessage twice directly to
#     payment.alerts. Proves alert-service's own guard, independent of the gate (this is
#     the guard a real relay crash/redelivery would exercise — see rpe-relay-service/AlertPublisher).
# ---------------------------------------------------------------------------
section "6b. Duplicate alert identity (same alertId sent twice directly to payment.alerts) — expect exactly 1 processed_alerts row"
DUP_ALERT_ID="4b7c2b8e-0000-4000-8000-000000000001"   # fixed UUID for reproducibility
ALERT_JSON="{\"alertId\":\"${DUP_ALERT_ID}\",\"eventId\":\"synthetic-dup-4b-001\","
ALERT_JSON+="\"accountId\":\"acct-dedup-4b-01\",\"ruleName\":\"velocity\","
ALERT_JSON+="\"reason\":\"synthetic duplicate-identity test\","
ALERT_JSON+="\"producedAt\":\"2026-09-13T12:00:00Z\"}"
for _ in 1 2; do   # same alertId twice
  echo "${DUP_ALERT_ID}:${ALERT_JSON}" \
    | docker compose exec -T redpanda rpk topic produce payment.alerts \
        -f '%k:%v\n'
done

# ---------------------------------------------------------------------------
# 7. INGEST (opt-in: INGEST=1, needs rpe-ingest-service on $INGEST_URL). Fixed ids: reruns hit dedup.
# ---------------------------------------------------------------------------
if [[ "${INGEST:-0}" == "1" ]]; then
  section "7. Ingest webhook — new 200 (PUBLISHED), duplicate 200 (1 row), bad signature 401 (0 rows), no accountId 200 (REJECTED)"
  ok_body="$(capture_body pay_e2e_ingest_01 '{"accountId":"acct-ingest-01"}')"
  webhook "new event"         evt_e2e_ingest_01     "$ok_body" 200
  webhook "duplicate event"   evt_e2e_ingest_01     "$ok_body" 200
  webhook "bad signature"     evt_e2e_ingest_badsig "$(capture_body pay_e2e_ingest_bad '{"accountId":"acct-ingest-01"}')" 401 deadbeef
  webhook "missing accountId" evt_e2e_ingest_rej_01 "$(capture_body pay_e2e_ingest_rej '{}')" 200
fi

section "Done producing. Pipeline is async — poll before asserting. See assertions.md."