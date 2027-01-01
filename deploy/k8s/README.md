# `deploy/k8s/` — FROZEN (ADR-17 Stage-6 exhibit; not maintained)

**Status: frozen as delivered.** The canonical **cloud** deployment of RPE is ECS Fargate (`chaosforge-infra/rpe/*.tf`,
sibling repo); the canonical **local** topology is [`docker-compose.services.yml`][compose]. This k8s stack (CNPG HA,
default-deny NetworkPolicies, Tempo/OTel observability) is the delivered ADR-17 Stage-6 artifact, kept as a portfolio
exhibit — it is **not** kept in parity with either canonical topology.

Consequences of the freeze:

- **Sizing here is not authoritative.** Resource requests/limits in `services/*.yaml` are frozen at delivery values; the
  ECS task definitions are the sole cloud sizing truth (they diverge — e.g. detection 512Mi here vs 1024MB on ECS —
  deliberately unreconciled).
- **The Prometheus config here (`observability/54-prometheus.yaml`) is exempt from the cross-repo scrape/rules parity
  discipline** (that discipline covers `../../monitoring/*.yml` and `chaosforge-infra/observability/prometheus.yml`
  only).
- New alert rules, dashboards, service env vars, or schema changes are **not** back-ported by default. Exception:
  `rpe-ingest-service` (ADR-33) was added on 2026-12-06 (`services/34-ingest.yaml`, the `ingest_role` wiring in `db/`,
  `netpol/41-allow-paths.yaml`, the `rpe-ingest` scrape job). The other manifests remain at delivery values.
- The ConfigMap rule copy in `observability/54-prometheus.yaml` is a ticket-specific PE2E-54 exhibit update, not a
  resumption of ongoing parity maintenance.

The superseded OTel Instrumentation CR formerly at `observability/52-instrumentation.yaml` lives at [`superseded/52-instrumentation.yaml`][otel-cr] (ADR-25).

[compose]: ../docker-compose.services.yml
[otel-cr]: ../../docs/adrs/superseded/52-instrumentation.yaml
