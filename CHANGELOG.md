# Changelog

Version history for revenue-protection-engine. Newest first. Each entry is a documentation/design
milestone; test counts are per service (detection / relay / alert / triage) at that point in time.

## v1.30 — 2027-01-01

`rpe-triage-agent` fallback and sweep alerting (ADR-15):

- `triage.verdicts` gains a bounded `reason` tag; series are registered at startup.
- The sweep now counts per-row publish failures and whole-sweep failures, and exposes
  `triage.sweep.last.success.seconds`.
- `monitoring/rules/triage.rules.yml`: alerts for rising LLM fallback share, sweep recovery, publish failure, sweep
  failure and stale sweep; mirrored in the k8s ConfigMap and loaded by both compose Prometheus configs.
- Not done: alert on a down triage target, cloud-provider Prometheus rule packaging (sibling repo), threshold
  calibration on real traffic.
- **Validation:** Local rule-copy sync check passed; triage Maven verify: 82 tests, 0 failures, 0 errors, 4 skipped.
  PR CI run [#143](https://github.com/amitvsatpathy90-source/revenue-protection-engine/actions/runs/53140764585) passed
  on `040e5c2`. Both canonical Prometheus configurations and the triage alert fixture passed with `v2.52.0` and
  `v2.55.1`.
- Added `RpeTriageCatchAllShareHigh` for a high `unexpected`/`other` share of fallbacks; allowlist review stays manual.

## v1.29 — 2026-12-07

`rpe-ingest-service` image publishing (ADR-33):

- CI `push-images` matrix gains `rpe-ingest-service` -> ECR repo `rpe/ingest`; tagging unchanged (immutable 12-character
  Git SHA).
- Not done: the `rpe/ingest` repo and the ingest ECS service (sibling repo, ADR-0405), Kafka SASL and ACLs on AWS, k8s
  apply on a live cluster.
- **Tests:** no code changed; ingest: 88 run as in v1.28.

## v1.28 — 2026-12-06

`rpe-ingest-service` infra wiring (ADR-33 item 13, ADR-20):

- `deploy/postgres/ingest-role.sql`: least-privilege `ingest_role` and `ingest` schema for fresh databases; verified
  on PostgreSQL 16 (migrations V1 to V3 apply as the role; writes outside its schema are denied).
- `deploy/kafka/provision-acls.sh`: `rpe-ingest` principal with WRITE, DESCRIBE on `payment.events`.
- `application.yml`: explicit Hikari `maximum-pool-size: 10`.
- Not done: k8s apply on a live cluster (manifests parsed, not applied), ECR and ECS wiring (sibling repo), pool tuning.
- **Tests:** ingest: 88 run (`mvn -f rpe-ingest-service/pom.xml verify`), measured 2026-12-06; no test code changed.

## v1.27 — 2026-12-06

`rpe-ingest-service` integration tests (ADR-33 item 12, ADR-25 R6):

- `InboxPostgresIntegrationTest`: V3 columns, trace-context round trip, dedup constraints, advisory lock exclusion,
  rollback with the interrupt flag set, partial-ack commit; all on real PostgreSQL.
- `IngestBoundaryIntegrationTest`: actuator auth matrix on the production JwtDecoder (in-test JWKS), exported ingest
  metrics, webhook edge statuses, traceparent stored on a signed request.
- Not done: `ingest_role`/k8s/ACL wiring, Kafka send path against a broker in an IT, TLS, OTLP trace
  stitching check.
- **Tests:** ingest: 88 run, 0 failures, 0 errors, 0 skipped (`mvn -f rpe-ingest-service/pom.xml verify`), measured
  2026-12-06 (73 unit, 15 integration).

## v1.26 — 2026-12-05

`rpe-ingest-service` metrics and trace propagation (ADR-25, ADR-33 item 11, ADR-19 R6):

- Counters for published rows, publish failures by reason (`kafka`, `timeout`) and failed cycles; backlog gauges
  (pending count, oldest age) refreshed from a cache every 10s.
- Trace context stored on `ingest.inbox` (Flyway V3: `traceparent`, `tracestate`), restored by the poller around each
  send; the observation-enabled `KafkaTemplate` injects it into `payment.events`. Missing context starts a fresh trace.
- `InboxPoller.runOnce` split into `publishBatch`/`publishRow`; cycle failures now log the stack trace.
- Docs: ADR-19 R6 and ADR-33 residual risks corrected; ADR-25 gains the inbox stitch; `postman/rpe-ingest.json`,
  root README Smoke Test and a rewritten `postman/README.md` token guide.
- Not done: `ingest_role`/k8s/ACL wiring, Testcontainers IT (management-port boundary, advisory lock, rollback on
  interrupt), TLS, runtime trace stitching check (needs an OTLP backend).
- **Tests:** ingest: 73 run, 0 failures, 0 errors, 0 skipped (`mvn -f rpe-ingest-service/pom.xml verify`), measured
  2026-12-05.

## v1.25 — 2026-12-03

Docs only: `rpe-ingest-service` counted as the fifth service (it is not an ADR-17 §7 extraction stage):

- `deploy/README.md`: "All four services" changed to "All five services".
- `deploy/docker-compose.services.yml`: Prometheus comment now says "all five service targets".
- Code unchanged by this doc pass.

## v1.24 — 2026-12-03

`rpe-ingest-service` management security and compose wiring (ADR-19, ADR-33):

- Actuator on 9084 now exposes `prometheus`, guarded by the ADR-19 OAuth2 resource-server chain (`SCOPE_metrics:scrape`,
  issuer and audience validated). Probes stay public; health detail is `when-authorized`.
- Three path-scoped chains: webhook (`/webhooks/razorpay`, `permitAll`, HMAC is the auth), actuator, and a deny-all
  fallback. ERROR dispatches are permitted so MVC's 404/405/413 are not masked as 403. Unknown paths return 403.
- `rpe-ingest-service` added to `deploy/docker-compose.services.yml` (8084 published, 9084 not), with a Dockerfile and a
  `rpe-ingest` Prometheus job.
- Verified manually: management-port auth matrix on 9084, Prometheus target up, `assert_e2e.sh` T0 PASS=18 FAIL=0 with
  `INGEST=1`.
- Not done: publish-failure and backlog metrics, trace propagation (ADR-25), `ingest_role`/k8s/ACL wiring, TLS,
  an automated test of the management-port boundary (Testcontainers IT).
- **Tests:** ingest: 55 run, 0 failures, 0 errors, 0 skipped (`mvn -f rpe-ingest-service/pom.xml verify`), measured
  2026-12-03.

## v1.23 — 2026-12-01

`rpe-ingest-service` edge hardening (ADR-33 item 10):

- Webhook body capped at `ingest.max-body-size` (64KB): 413 before verification, bounded read covers chunked bodies.
- Actuator moved to `management.server.port` (9084, `health,info`); `/actuator/**` is no longer served on 8084 (ADR-19).
- Tomcat request threads are platform threads (`spring.threads.virtual.enabled=false`); the inbox insert stays off
  virtual threads (ADR-01). Hikari `connection-timeout` 2s so pool exhaustion returns 5xx inside the gateway's 5s
  window.
- Not done: rate limiting (ALB/WAF), publish-failure and backlog metrics with an export path, trace propagation
  (ADR-25), `ingest_role` and k8s/ACL wiring, TLS.
- **Tests:** ingest: 55 run, 0 failures, 0 errors, 0 skipped (`mvn -f rpe-ingest-service/pom.xml verify`), measured
  2026-12-01.

## v1.22 — 2026-11-30

`rpe-ingest-service` (ADR-33 ACCEPTED): signed Razorpay `payment.captured` webhooks to `payment.events`:

- Postgres inbox with idempotent insert; `InboxPoller` (`SmartLifecycle`, platform thread `rpe-ingest-publisher`,
  ADR-01/22) publishes PENDING rows under an advisory transaction lock, marks PUBLISHED after the broker ack.
- Failure handling: a failed send commits only acknowledged rows; an interrupt rolls the cycle back; monotonic cycle
  budget; `markPublished` guarded on status PENDING. Ordering is best effort, delivery is at-least-once.
- Flyway V2: CHECK requiring a non-empty `account_id` on forwarded rows. `BoundaryHandler` + ArchUnit rule (ADR-21).
- `synthetic-e2e/` section 7 (`INGEST=1`): new, duplicate, bad-signature and missing-account webhooks (assertions
  I1-I4).
- Triage config pinned: `max-poll-records` 5 (1 under `ollama-local`), 60s shutdown phase under `ollama-local` (ADR-32).
- Not done: body-size cap, rate limiting, actuator port separation, publish-failure metrics, trace propagation, TLS.
- **Tests:** ingest: 49 run, 0 failures, 0 errors, 0 skipped (`mvn -f rpe-ingest-service/pom.xml verify`), measured
  2026-11-30.

## v1.21 — 2026-11-21

Ollama dev chat provider and a tools-free verdict call (`rpe-triage-agent`):

- `ollama-local` profile (OpenAI client at `/v1`, OTLP metrics export off); `triage.llm.max-tool-rounds`
  (default 3, valid 1..3, startup-validated), set to 1 in `ollama-local`.
- The verdict call after the last permitted tool round carries no tool definitions; the violated `validated()` rule
  is logged on failure.
- `scripts/triage-ollama-replay/`: diagnostic replay harness for two captured requests (not an e2e test).
- Measured on llama3.2:3b, Ollama 0.40.16, lab only: 8/20 `LLM_TRIAGED` in a mixed batch; all degraded rows
  `schema-validation`; 4/4 logged failures `verdict missing narrative`. Not measured: OpenAI behavior.
  See ADR-31.
- Not done: prompt change for the narrative, native Ollama starter comparison, OTEL export fix for other profiles.
- **Tests:** harness: 9 offline pytest cases. Triage: 72 run, 0 failures, 0 errors, 0 skipped
  (`mvn -f rpe-triage-agent/pom.xml verify`), measured 2026-11-21. No new Java tests.

## v1.20 — 2026-11-14

Per-verdict evidence-grounding signals (observability only; `rpe-triage-agent`, no contract change):

- `EvidenceValidator.Result` carries `supplied` and `dropped`; pure `classify(Result)` yields
  `EVIDENCE_STRIPPED | EVIDENCE_PARTIAL_DROP | NO_EVIDENCE`.
- `TriageAgent` emits `triage.verdict.signal{signal}` and one log line per flagged verdict (`alert_id`, signal names,
  `supplied` and `dropped` counts only).
- `RagEvalPgVectorIntegrationTest` is now tagged `rageval` and excluded from the default test run;
  opt in with `-Prageval` (Surefire `groups`/`excludedGroups` via `test.includeTags`/`test.excludeTags`).
- Not done: confidence calibration, human-review routing, severity comparison against the degraded
  fallback, any `payment.alerts.triaged` schema change, a test of the counter/log emission itself.
- **Tests:** `EvidenceSignalTest` (4 cases: classification and counts). Triage: 68 run, 0 failures,
  0 skipped, measured 2026-11-14 (`mvn clean verify`, harness excluded). Harness via `-Prageval`:
  1 run, 0 failures, 0 skipped. 65 → 68 = −1 harness, +4 new.

## v1.19 — 2026-11-09

RAG goes live on the v1 keyed-lookup path (runtime change, `rpe-triage-agent` only):

- **Retrieval:** `TriageService` retrieves by exact `rule_name` (`RagRetrievalClient.retrieveByRule` →
  `TriageVectorRepository.findByRuleName`, `ORDER BY id LIMIT topK`). No embedding call on the v1 path; chat-CB-open
  still skips RAG entirely. The R4j chain is shared between `retrieve` and `retrieveByRule`. `TriageService` no longer
  takes a `RagEmbeddingClient`; embedding code and config stay for the v2 similarity corpus.
- **Observability / safety:** untagged counter `triage.rag.retrieval.empty` (keyed lookup found no row);
  `findByRuleName`
  runs with a 3s JDBC statement timeout so an abandoned query releases its pooled connection.
- **Tests:** keyed-lookup service tests, a seed-vs-`TOOLS_BY_RULE` consistency test, `RagRetrievalClientTest` (R4j chain
  on both entry points: error, timeout, circuit-open, bulkhead-full), and the first repository integration test on real
  pgvector (Docker-gated). Triage: 65 run, 0 failures, 0 skipped, measured 2026-11-09.
- **ADR-30 v1.5.0 (ACCEPTED).** Not decided here: `corpus_mode` on `TriagedAlertMessage`, deleting dormant embedding
  code, a UNIQUE constraint on `rule_name`. No faithfulness measurement; the prompt grows by one chunk per alert.

## v1.18 — 2026-11-05

RAG retrieval-selection evaluation (test scope; no runtime behavior change):

- **Eval harness** under `rpe-triage-agent` test scope: synthetic 300-chunk corpus, Ollama `mxbai-embed-large`
  embeddings (test-scoped `spring-ai-starter-model-ollama`), TopK / dedup / MMR / relative-floor selectors, executable
  hard invariants and printed soft gates. Skips without Docker + Ollama; a skip is not a measurement.
- **Finding (lab-only):** no label-free selector (dedup, MMR, relative floor) beat plain TopK on prod-shaped pools.
  Single templated corpus, one seed, non-prod embeddings, no faithfulness measurement. No runtime change.
- **ADR-30 v1.4.0 (PROPOSED):** evaluation findings recorded; placeholder-gate proposal (D2) superseded and never
  implemented; v1 retrieval decided as exact `rule_name` lookup (D3), implementation pending a later runtime release.
- Triage tests: 52 (1 env-gated RAG eval, skipped by default), measured 2026-11-07.

## v1.17 — 2026-09-11

Internal rule-filename references scrubbed from world-facing docs (CHANGELOG, `deploy/README.md`,
all `docs/adrs/*.md`) — those filenames are gitignored development tooling, not meant for external
readers; replaced with descriptive phrasing. No code content changed; ADR semantics preserved.

## v1.16 — 2026-07-25

Audit closure remainder + v1.15 verification debt cleared:

- **v1.15's "honest caveat" is closed:** full `mvn clean verify` ×4 against the renamed/collapsed
  tree, Testcontainers ITs running for real (OrbStack socket exported, not self-skipped) —
  detection 109 (4 = env-gated `SaslAclSmokeTest` skips), relay 5, alert 12, triage 40;
  0 failures, 0 errors.
- **Per-service `.dockerignore` ×4** (audit finding): compose builds use each service dir as
  context (`build: ../rpe-<svc>`), where the root `.dockerignore` never applied — `target/`
  (full build output) uploaded with every image build context. Image contents were never
  affected (Dockerfiles COPY pom.xml/src selectively); this trims context transfer.
- **Root `.dockerignore` patterns made recursive** (`**/target/`, `**/build/`, `**/out/`): its
  own COPY-regression guard only matched root-level dirs, not the four service `target/` trees.
- **Kafka consumer relay trigger de-drifted** to the v1.15 collapse (interface snippet →
  concrete `PostgresNotifyRelayTrigger.awaitSignal` contract). `check-doc-drift.sh` green.

## v1.15 — 2026-07-25

Three-repo over-engineering audit closure (build hygiene + rename; no behavior change intended):

- **Package/coordinates rename `com.example.rpe` → `io.rpe`** (groupId `com.example` → `io.rpe`, all
  four services). A coordinated cut: package trees, imports, ArchUnit package strings, Kafka
  `TRUSTED_PACKAGES`, and the detection CB `ignoreExceptions` FQN in `application.yml` — local and
  AWS change together, so no parity fork; LOCAL-PARITY's "the AWS work changed zero yml" claim is
  about the AWS work and stands. ADRs untouched (historical record of the `com.example` era).
  Verified: `mvn test-compile` ×4 green; all four `*ArchTest` suites green (7/4/5/4 = 20 tests).
- **Detection boot jar no longer ships dev diagnostics:** BlockHound + reactor-tools excluded at
  repackage (compile scope retained — `DevConfig` imports them; dev `spring-boot:run` runs off the
  classpath and is unaffected). Enabling `rpe.dev.*` against a repackaged jar now fails fast.
- **Triage Resilience4j pins** moved under a `resilience4j-bom` 2.4.0 import (six per-module
  `<version>` tags dropped).
- **`RelayTrigger` collapsed into `PostgresNotifyRelayTrigger`:** single impl, and `signal()` had
  zero callers — its own javadoc called it dead since the ADR-17 §7 Stage 1 extraction. The ADR-05
  signal-is-an-optimisation invariant now lives on `awaitSignal`'s javadoc.
- **k8s manifests gain CPU/memory `requests`** (memory request = existing limit, so scheduling
  semantics are unchanged; CPU uncapped to avoid throttling); `deploy/README.md` de-staled (Stages 1–5 complete, this
  compose canonical, Stage 6 authored/e2e-pending).
- Repo newly git-tracked (baseline + per-refactor commits; oauth `keys/` verified ignored).
- **Pin-drift gate + Renovate** (the audit's duplicate-pins finding, closed without a shared BOM):
  `scripts/check-pin-drift.py` (ci.yml `pin-drift` job) fails the build when a coordinate declared
  in ≥2 POMs — or any `io.github.resilience4j` artifact repo-wide (the POMs pin disjoint r4j
  artifactIds, invisible per-coordinate) — resolves to more than one version; `renovate.json`
  keeps pins aligned on upgrade (one Renovate PR updates every declaring POM). A shared BOM was
  rejected deliberately: a local one breaks the `mvn -f` matrix and per-service Docker contexts (ADR-17 §3.5
  module-deletion=rollback), and the only $0 registry (GitHub Packages) requires PAT
  auth even for public consumption — polluting the credential-free CI/Docker posture. Verified:
  positive pass on the real POMs (3 shared coordinates incl. the Boot parent), negative run
  catches seeded coordinate and group drift.
- **Honest caveat:** full `mvn verify` (testcontainers suites) has NOT been run against these
  changes; compile + ArchUnit is the verification level recorded here.

## v1.14 — 2026-07-06

ADR-26 (detection ordering-and-recovery correctness; EADIE audit; ACCEPTED):

- `asyncAcks=true` on the payment container — lane VTs ack in completion order, not offset order;
  without it the committed watermark can pass an in-flight event (silent permanent loss on crash).
  Pinned by `KafkaConfigAckPropertiesTest`.
- `automaticTransitionFromOpenToHalfOpenEnabled: true` on the `redis` CB — the ADR-02 fallback stops
  all traffic to an open breaker, so R4j's lazy OPEN→HALF_OPEN never fires without it (permanent
  wedge). Pinned by `RedisCircuitBreakerAutoTransitionTest`.
- `CbFallbackHandler` rewritten around a single lock-owned `dispatch(accountId, task)` routing API,
  closing two transition races (stranded offer, mid-drain ordering inversion).
- Post-gate DLT records now carry `x-rpe-outcome`/`-rule`/`-reason` headers so a dedup-blocked
  re-driven `ALERT_UNDURABLE` alert can be reconstructed deterministically (same UUIDv5) instead of
  lost silently; `dlt-redrive.sh` now re-emits original headers on re-produce.
- Known Limitations: the SIGKILL safety-net and CB-buffer-loss-≠-data-loss claims are now genuinely
  true (were aspirational before ADR-26).

Code unchanged by this doc pass — all four services green (detection 91, relay 5, alert 10, triage 31).

## v1.13 — 2026-07-02

Arch-audit fixes (all four full-verify green: detection 82, relay 5, alert 10, triage 31):

- ADR-24 R2 resolved — `rate_limit.lua` clock moved to `redis.call('TIME')` (one server clock for all
  replicas), removing inter-replica skew from the shared token bucket.
- Detectors pinned `@Order` (velocity 10 → zscore 20 → geo 30) + `DetectorPrecedenceTest` — multi-fire
  precedence is part of the `alert_id` contract.
- All three DLT recoverers use a `byte[]`→`ByteArraySerializer` type-map so poison records stay
  byte-faithful.
- Relay `AlertPublisher` javadoc corrected — `payment.alerts` is at-least-once-on-topic + mandatory
  consumer dedup, not exactly-once.
- +3 Known Limitations (alert-emission vs state-mutation ordering, at-least-once topic, unbounded
  PENDING outbox on relay outage).

## v1.12 — 2026-06-30

ADR-25 (distributed tracing; ACCEPTED): app-level Micrometer Observation → OTel → OTLP supersedes the
k8s OTel Java agent (only in-code instrumentation stitches the outbox hop); W3C
`traceparent`/`tracestate` persisted as `outbox` columns (Flyway V5) + restored by the relay; Kafka
`setObservationEnabled` on all containers/templates; fail-open. `inject-java` annotations removed from
all four Deployments.

## v1.11 — 2026-06-27

ADR-17 §7 Stage 6 — CNPG HA cluster; per-service schemas + login roles + least-privilege GRANTs;
Flyway scoped to owning schema; per-service DB credential Secrets; OrbStack k8s canonical topology (`deploy/k8s/`:
CNPG + Redpanda + Redis, four service Deployments, default-deny NetworkPolicies, OTel
Operator + Collector + Tempo + Grafana + Prometheus). Full pipeline e2e verified across schema
boundaries.

## v1.10 — 2026-06-18

ADR-17 §7 Stage 5 — `deploy/docker-compose.services.yml` flipped to canonical (+
`monitoring/prometheus.services.yml` scraping all four services); root `docker-compose.yml` re-labeled
the all-in-one dev convenience.

## v1.9 — 2026-06-18

ADR-17 §7 Stage 4 — per-consumer additive-evolution contract tests + ArchUnit cross-service-import
guards on all four services + detection-core confinement guard; triage gained its first ArchTest.
Test counts: detection 55, alert 9, relay 4, triage 27.

## v1.8 — 2026-06-18

ADR-17 §7 Stage 3 — the root module's `src/` + `pom.xml` moved into the `rpe-detection-service/`
sibling (zero source edits); root carries no pom; all four services are symmetric
`mvn -f <svc>/pom.xml verify` siblings. detection 50/50, relay 3/3.

## v1.7 — 2026-06-18

ADR-18 (one DLT per consumer group on `payment.alerts`; `payment.alerts.triage.DLT` sole-writer
`rpe-triage-agent`; custom `DeadLetterPublishingRecoverer` required; ACCEPTED).

## v1.6 — 2026-06-18

ADR-17 §7 Stage 2 — alert-actioning extracted to `rpe-alert-service` (owns `processed_alerts`; core
50/50, alert 5/5).

## v1.5 — 2026-06-17

ADR-17 §7 Stage 1 — relay extracted to `rpe-relay-service` (core 52/52, relay 3/3).

## v1.4 — 2026-06-17

ADR-17 (decompose into 4 independently deployable services; ACCEPTED); + updated internal decomposition ruleset
file; + Service Topology section; + `deploy/` target topology.

## v1.3 — 2026-06-14

ADR-16 implemented — core at Boot 4.1.0 + Spring Kafka 4.0, triage at Boot 4.1.0 + Spring AI 2.0.0.

## v1.2 — 2026-06-13

ADR-16 (Spring Boot 4.1.x migration; ACCEPTED); + updated internal migration ruleset.

## v1.1 — 2026-06-12

+ `rpe-triage-agent` module (Spring AI, ADR-15): stack entry, runtime rows, constraints, limitations,
  commands.

## v1.0

Trimmed core (~135 lines, hard constraints only).
