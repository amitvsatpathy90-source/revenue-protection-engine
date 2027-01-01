# rpe-triage-agent

Advisory AI triage downstream of `payment.alerts` (ADR-15). It consumes alerts on its own `read_committed` group.
A Resilience4j-bounded Spring AI tool-calling loop runs at most 3 rounds, enforced in code. The output,
`{severity, narrative, evidence[], confidence, triage_status}`, goes to `payment.alerts.triaged`.

**The LLM never gates detection, alert identity or delivery.** With the LLM endpoint down, verdicts keep flowing as
`DEGRADED_RULE_BASED` with a static rule-to-severity mapping.

Binding docs: [`ADR-15.md`](../docs/adrs/ADR-15.md) (rationale) and [`ADR-29.md`](../docs/adrs/ADR-29.md) (enforcement).
On conflict, root System Invariants win.

## Build and run

Standalone module, not aggregated by the core pom. Deleting the module is a full rollback, and the core build never sees
Spring AI.

```bash
mvn -f rpe-triage-agent/pom.xml verify   # all provider interaction stubbed
mvn -f rpe-triage-agent/pom.xml -Prageval -Dtest=RagEvalPgVectorIntegrationTest test   # opt-in; needs Docker + Ollama
mvn -f rpe-triage-agent/pom.xml spring-boot:run # needs DB_PASSWORD (+ optional SPRING_AI_OPENAI_API_KEY)
docker compose --profile triage up -d            # containerised, from repo root
```

Without `SPRING_AI_OPENAI_API_KEY` the module starts normally and every verdict is `DEGRADED_RULE_BASED` — that is the
designed degraded mode, not an error.

## Local Ollama smoke (ADR-31)

Requires Compose infrastructure and a running Ollama with `llama3.2:3b` pulled.

Start the triage service from the repository root in a separate terminal:

```bash
TRIAGE_OLLAMA_MODEL=llama3.2:3b \
mvn -f rpe-triage-agent/pom.xml spring-boot:run \
  -Dspring-boot.run.profiles=dev,ollama-local
```

Inject 20 synthetic alerts across the three detection rules:

```bash
for i in $(seq 1 20); do
  RULE=$(printf '%s\n' velocity zscore geo |
    sed -n "$(( (i - 1) % 3 + 1 ))p")
  ID=$(uuidgen | tr 'A-Z' 'a-z')

  printf '{"alertId":"%s","eventId":"evt-batch-%s","accountId":"acc-smoke-1","ruleName":"%s","reason":"smoke test","producedAt":"%s","schemaVersion":"1"}\n' \
    "$ID" "$i" "$RULE" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" |
    docker compose exec -T redpanda rpk topic produce payment.alerts -k acc-smoke-1
done
```

Inspect the resulting triage outcomes:

```bash
docker compose exec -T postgres psql -U rpe -d rpe -c \
  "SELECT rule_name, triage_status, verdict->>'degradedReason' AS reason, count(*)
   FROM triage.triaged_alerts
   WHERE created_at > now() - interval '30 minutes'
   GROUP BY 1,2,3
   ORDER BY 1,2;"
```

This is a manual application-level smoke test. Alerts are injected directly into `payment.alerts`, bypassing detection
and relay, so it does not exercise the full pipeline.

## Signals (port 8081)

| Metric                                          | Meaning                            |
|-------------------------------------------------|------------------------------------|
| `triage_llm_latency_seconds{provider,outcome}`  | Per-call LLM latency               |
| `triage_tool_rounds`                            | Agent loop rounds                  |
| `triage_verdicts_total{triage_status,reason}`   | Verdicts by status and reason      |
| `resilience4j_circuitbreaker_state{name="llm"}` | LLM circuit breaker state          |
| `triage_consumer_lag{group}`                    | Consumer lag                       |
| `gen_ai_client_token_usage`                     | Token cost (Spring AI observation) |
| `triage_tool_account_mismatch{tool}`            | Tool asked for a non-alert account |

- `outcome` is one of `success`, `timeout`, `circuit_open`, `bulkhead_full`, `rate_limited` or `error`.
- Rounds saturating at 3 with low confidence means assumption #3 is failing (ADR-15 §8).
- `triage_status` is `LLM_TRIAGED`, `DEGRADED_RULE_BASED` or `PUBLISH_FAILED`.
- Slow provider opens the breaker while degraded verdicts still flow (§6.1 demo signal).
- Rising lag with an open breaker indicates provider degradation.
- An account mismatch is a live injection-attempt signal.

## Alerts

Rules are in `monitoring/rules/triage.rules.yml`:

- `RpeTriageLlmFallbackRising`
- `RpeTriageSweepRecovery`
- `RpeTriagePublishFailing`
- `RpeTriageSweepFailing`
- `RpeTriageSweepStale`
- `RpeTriageCatchAllShareHigh`

Test them with `promtool test rules monitoring/tests/triage.rules.test.yml`.

### Limits

- A sustained LLM outage is absorbed into the 6h baseline and the alert resolves, so watch the circuit breaker too.
- A fresh deploy with no LLM can fire once. A sweep rollback can recount a recovery.

### Catch-all review (manual)

Allowlist a failure type only once it is understood and recurring.

- Find causes in `verdict->>'degradedReason'` on `triage.triaged_alerts`, or in `LLM triage degraded` logs.
- `unexpected:*` always collapses to `unexpected`. Throw a named `TriageAgentException`, then add the name to `REASONS`.
- `other` means a reason is missing from `REASONS`.
- After a publish failure, the sweep stores `stale-pending-sweep`. Only logs keep the original reason.

## Verify

```bash
curl -s http://localhost:8081/actuator/prometheus | grep -E "resilience4j_circuitbreaker_state|gen_ai"
psql "$DB_URL" -c "SELECT triage_status, count(*) FROM triage.triaged_alerts GROUP BY triage_status;"
kafka-console-consumer --bootstrap-server localhost:19092 --topic payment.alerts.triaged --from-beginning
```

## Invariants

- Inbox `INSERT … ON CONFLICT DO NOTHING` on UUIDv5 `alert_id` runs **before** the LLM call. Redelivery is never
  duplicate spend (a replay test pins this).
- Round budget is a `for` loop, not a prompt instruction.
- Tools are read-only and account-scoped via `ToolContext` (model-supplied account ids are verified; mismatch = bounded
  error + counter).
- Evidence items must reference tool-call IDs from this run; fabricated evidence is stripped, confidence downgraded,
  `evidence_stripped=true`. Per-verdict signals (`EVIDENCE_STRIPPED`, `EVIDENCE_PARTIAL_DROP`, `NO_EVIDENCE`) are
  counted as `triage.verdict.signal{signal}` and logged by `alert_id`. Diagnostic only: they do not calibrate confidence
  or route to review, and the checks cover provenance, not correctness.
- `DegradedTriageFallback` has zero Spring AI imports — it must survive the dependency being deleted.
- Stale `PENDING_TRIAGE` rows (crash window) get degraded verdicts from the sweep; the LLM is never re-called for them.
- Prompts/completions never appear in logs or span attributes. Token counts only.
