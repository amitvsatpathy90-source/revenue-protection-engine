# `deploy/`: RPE microservices topology (ADR-17)

Canonical deployment topology for RPE: five independently deployable services, extracted with the ADR-17 §7 strangler
pattern.

- Decision: [`ADR-17.md`](../docs/adrs/ADR-17.md)
- Topology file: [`docker-compose.services.yml`](docker-compose.services.yml)
- `k8s/` is frozen and unmaintained. Cloud canonical is ECS (`chaosforge-infra/rpe/`). See
  [`k8s/README.md`](k8s/README.md).

## Services

| Service                 | Port | Responsibility                        | Sole writer of                        |
|-------------------------|------|---------------------------------------|---------------------------------------|
| `rpe-detection-service` | 8080 | Ingest, Lua gate, detectors, HTTP     | Redis keys, `outbox` rows             |
| `rpe-relay-service`     | 8082 | `outbox` to `payment.alerts`          | `outbox` status only                  |
| `rpe-alert-service`     | 8083 | `payment.alerts` consumer, idempotent | `processed_alerts`                    |
| `rpe-triage-agent`      | 8081 | Advisory LLM enrichment and RAG       | `triaged_alerts`, `triage_rag_corpus` |
| `rpe-ingest-service`    | 8084 | Razorpay webhook to `payment.events`  | `inbox` rows                          |

- Build context for each service is `../<service-name>`.
- Detection runs the atomic Lua gate, the detectors and the `outbox` writer.
- Relay publishes in a Kafka transaction. Exactly-once is realized at consumers through dedup.
- Triage publishes to `payment.alerts.triaged`.
- Ingest verifies the webhook HMAC and goes through `inbox`. Its actuator is on 9084 (not published).
- The repo root has no pom. Each service builds with `mvn -f <svc>/pom.xml verify` and ships its own `Dockerfile`.
- PostgreSQL is built from `deploy/postgres/Dockerfile` (pgvector, `jit=off`).
- The alert service runs its own Flyway history (`flyway_schema_history_alert`).

## Run

Run from the repo root. Prerequisite: `cp .env.example .env` and set `POSTGRES_PASSWORD` and `GRAFANA_PASSWORD`.
`--env-file` is required because `-f deploy/…` makes `deploy/` the project directory, so the root `.env` is not
auto-discovered.

```bash
# Canonical topology; exceeds 8GB, don't run alongside load benchmarks
docker compose --env-file .env -f deploy/docker-compose.services.yml up -d

# Independent deployability check: one service plus infra, peers absent
docker compose --env-file .env -f deploy/docker-compose.services.yml up -d postgres redpanda redis rpe-relay-service

# Single-host dev: infra, plus detection on host via mvn and triage profile
docker compose up -d
```

## Invariants (ADR-17)

- Services communicate only asynchronously over Kafka. A down peer causes backlog (uncommitted offsets or `PENDING` rows
  that drain on recovery), never an upstream error.
- Contracts are schema-only. Each service declares its own `@JsonIgnoreProperties` records with `schema_version`. There
  is no shared `rpe-common` jar.
- Each table has one owning writer. `outbox` and `processed_alerts` are published interfaces with read-only or
  status-only cross-service access.
- Each service boots, verifies and runs with every peer absent. Builds are not reactor-aggregated.
- The detection core is indivisible. Velocity, z-score, geo and dedup are one atomic Redis round-trip behind a
  per-account single-threaded lane.

## Data isolation

One physical Postgres, Redis and Kafka. Isolation is logical: single-writer table ownership and contract-grade access
(ADR-17 §3.4). There is no database per service because the transactional outbox needs detection (writer) and relay
(reader) to share `outbox`.

Production isolation path: a Postgres schema and role per service, with grants scoped to contract columns (ADR-17 §5.3).
These grants are authored in `k8s/db/` and are not applied in the lab:

```sql
-- Illustrative production grants
GRANT SELECT, UPDATE (status, attempts) ON outbox TO relay_role;
GRANT SELECT ON processed_alerts TO triage_role;
```

## Observability

- The canonical compose mounts [`prometheus.services.yml`](../monitoring/prometheus.services.yml). It scrapes
  `rpe-detection-service:8080`, `rpe-relay-service:8082`, `rpe-alert-service:8083`, `rpe-triage-agent:8081`,
  `rpe-triage-agent:8081` and `rpe-ingest-service:9084`
- The root dev compose uses [`prometheus.yml`](../monitoring/prometheus.yml), with detection on the host at
  `host.docker.internal:8080`.
- Each service exposes `/actuator/prometheus`. Aggregation happens at the scrape layer (ADR-17 §6).
- No metric may carry `account_id`, PII or a high-cardinality tag.
- Tracing is app-level and fail-open (ADR-25: Observation, OTel, OTLP). The collector and Tempo exist only in
  `k8s/observability/`, so compose runs drop spans harmlessly.

## RAG corpus embeddings

[`generate-rag-corpus-embeddings.sh`](scripts/generate-rag-corpus-embeddings.sh) is a one-time operator tool (ADR-30)
that generates OpenAI embeddings for the hand-authored corpus. It needs `curl`, `jq` and a real
`SPRING_AI_OPENAI_API_KEY`, and is not part of `mvn verify` or CI.

- Not needed on the v1 path: retrieval is an exact `rule_name` lookup with no embedding call.
- [V3 seed](../rpe-triage-agent/src/main/resources/db/migration/V3__seed_triage_rag_corpus.sql) seeds placeholder
  vectors.
- Edit V3 to use generated vectors only before it is applied to a persistent database. After that, real vectors need a
  new migration.

## Known gaps

- The `k8s/` in-cluster e2e run (CNPG, schemas and grants, NetworkPolicies, OTel/Tempo) is still pending. Until it is
  attested, this compose file is the only verified topology.
