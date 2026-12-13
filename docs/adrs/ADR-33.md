---
asset_id: adr-33-rpe-ingest-service
asset_path: docs/adrs/ADR-33.md
asset_type: adr
version: 1.5.0
created: 2026-11-21
last_updated: 2026-12-06
status: ACCEPTED
reversal_cost: MEDIUM
owner: amit
tags: [ ingest, webhook, razorpay, idempotency, inbox, kafka, public-surface, lab-validated ]
---

# ADR-33 — rpe-ingest-service: signed gateway webhooks to payment.events

## Status

`ACCEPTED` (2026-11-30) — implemented and verified on compose: ingest tests, runtime publish, and the synthetic
E2E ingest section (`INGEST=1`). Lab-validated only; no production traffic. AWS exposure (ALB, TLS) is out of scope
here; the AWS front door is API Gateway in front of an internal ALB. Related: ADR-11 (additive `PaymentEvent`
evolution), ADR-22 (shutdown windows).

## Context

Detection consumes `payment.events` (`PaymentEvent`: `eventId`, `accountId`, `amount`, `lat`, `lon`, `timestamp`,
`schemaVersion`). Gateway test-mode webhooks (Razorpay) should drive it with no detection change. The gateway
documents at-least-once delivery, a unique per-event header, no ordering guarantee, a 2xx-within-5s acknowledgement
and non-2xx treated as failure. A webhook carries no `lat`/`lon`.

## Decision

1. New module `rpe-ingest-service` (own pom). It is the only public RPE surface.
2. `POST /webhooks/razorpay`: verify `X-Razorpay-Signature` (HMAC-SHA256 over the raw request bytes, constant-time
   compare) before parsing. The service refuses to start without a webhook secret.
3. Acknowledge 2xx only after a durable Postgres inbox insert. Signature checked first: failure is 401. An authentic
   request without the delivery-id header is 400. Every other authentic outcome (forwardable, ignored, rejected,
   stale, unparseable, duplicate) is stored or recognised and acknowledged 2xx, since a retry cannot change it.
   Storage failure is 5xx (the gateway retries).
4. No logic depends on event order. Only `payment.captured` is forwarded; every other event is recorded `IGNORED`.
5. Two uniqueness constraints: `event_id` (header `x-razorpay-event-id`, delivery dedup) and `payment_id` among
   forwarded rows (business dedup). `PaymentEvent.eventId` = payment id.
6. Mapping: `accountId` from `notes.accountId`; missing or unmappable → 2xx, stored `REJECTED` with a reason, not
   forwarded. `lat`/`lon` from a deterministic per-account home location in config, with an optional scenario
   override read from `notes`. `schemaVersion` "1". Only INR is accepted; other currencies are stored REJECTED
   (unsupported-currency).
7. Staleness gate: captured events older than `ingest.max-event-age` are stored `STALE` and not forwarded (detection
   windows use broker ingest time).
8. The inbox records the server-side `received_at`. One active poller publishes pending rows to `payment.events`,
   scanning in `received_at` order, and sets `received_at` as the Kafka record timestamp, so poller backlog does
   not shift detection time. Requires `payment.events` to use `message.timestamp.type=CreateTime`. Rows newer than
   `ingest.poller.settle-delay` (2s) are not published, which narrows the window in which out-of-order commits can
   invert order. Per-account order is best effort, not guaranteed. A failed send stops the batch, and a cycle stops
   at `ingest.poller.cycle-budget` (10s). Publishing is at-least-once; detection dedups on `eventId`.
9. Poller mechanics. Publishing runs on the platform thread `rpe-ingest-publisher` (`SmartLifecycle`; ADR-01, ADR-22)
   under a PostgreSQL advisory transaction lock, so one instance publishes at a time. The Kafka record key is
   `accountId`, and a Flyway V2 CHECK requires a non-empty `account_id` on PENDING and PUBLISHED rows. A row is marked
   PUBLISHED after the broker ack, guarded on status PENDING with a one-row check. A failed send commits only already
   acknowledged rows and stops the batch; an interrupt (including Kafka `InterruptException`) rolls the cycle back.
   Producer: `acks=all`, idempotence on, bounded `max.block.ms` (3s), `request.timeout.ms` (2s),
   `delivery.timeout.ms` (4s).
10. Edge hardening (2026-12-01). Tomcat request threads are platform threads (`spring.threads.virtual.enabled=false`),
    so the inbox insert stays off virtual threads (ADR-01). A body above `ingest.max-body-size` (64KB) is refused with
    413 before verification. Hikari `connection-timeout` is 2s, so pool exhaustion returns 5xx inside the gateway's 5s
    acknowledgement window. The actuator (`health,info,prometheus`; OAuth2-guarded per ADR-19) is served on
    `management.server.port` (9084), not on the public webhook port (ADR-19).
11. Observability (2026-12-05). Counters: `rpe.ingest.inbox.published` (counted after commit),
    `rpe.ingest.publish.failures{reason=kafka|timeout}`, `rpe.ingest.poller.cycle.failures`. Gauges
    `rpe.ingest.inbox.pending` and `rpe.ingest.inbox.pending.oldest.age` read a cache the poller refreshes at most
    every `ingest.poller.stats-interval` (10s), so a scrape never queries the database; a failed refresh keeps the
    last value. The webhook's trace context is stored per row and restored around each send (ADR-25, 3a).
12. Integration tests (2026-12-06). `InboxPostgresIntegrationTest` (V3, dedup constraints, advisory lock, rollback with
    the interrupt flag set, partial acknowledgement) and `IngestBoundaryIntegrationTest` (ADR-19 matrix on the real
    JwtDecoder, metrics export, webhook edge statuses, trace capture) run on Testcontainers PostgreSQL with no broker.
    The Kafka send path stays covered by unit tests and the compose e2e.
13. Infra wiring (2026-12-06). Database: `deploy/postgres/ingest-role.sql` provisions `ingest_role` (owns schema
    `ingest`, CONNECT only, search_path pinned) for fresh databases; compose keeps the shared `rpe` user. Kafka:
    `rpe-ingest` holds WRITE, DESCRIBE on `payment.events` and IDEMPOTENT_WRITE (ADR-20). Pool: `maximum-pool-size` is
    explicit at 10 and is retuned after the webhook load test. The frozen k8s stack is not extended (see its README).

## Alternatives Considered

| Option                                      | Outcome                                                 |
|---------------------------------------------|---------------------------------------------------------|
| Publish to Kafka inside the request         | A broker stall breaks the 5s acknowledgement. Rejected. |
| Make `lat`/`lon` optional in `PaymentEvent` | Changes the detection contract. Rejected.               |
| IP geolocation                              | External and non-deterministic. Rejected.               |
| Derive `accountId` from payer contact data  | Puts PII in the pipeline. Rejected.                     |
| Forward `authorized` / `order.paid` too     | Double-counts one payment. Rejected.                    |

## Consequences

- Geo-rule results on ingested traffic use simulated geography; any claim must say "synthetic geo".
- Late deliveries beyond the bound are recorded but never reach detection.
- Missed webhooks are not reconciled in the MVP (no order/payment fetch).
- Detection time for an event is its receipt time, not its publish time. Out-of-order publication would skip geo
  checks (non-positive delta), so per-account order matters; the design only approximates it (decision 8, best
  effort), and a residual inversion window remains.

## Residual Risks

- Verified against Razorpay's docs samples: `amount` is in the smallest currency sub-unit, and `payment.captured`
  carries `payment.entity.{id,amount,currency,notes}` plus a top-level event `created_at`. Not verified: whether
  `notes` set on the order propagate to the payment entity in live test-mode webhooks.
- The Kafka record key is `accountId`; that this matches the key detection expects was not re-checked.
- Broker behavior with explicit old record timestamps: verified on the compose Redpanda with default topic config (a
  record stamped 10 minutes in the past kept that timestamp on read-back, 2026-11-22). Not verified: much older
  stamps, topic-level overrides on `payment.events`, other brokers.
- The backlog `count(*)` is O (backlog); the 10s refresh bounds the cost.
- No rate limit in the service; it belongs at the ALB/WAF. The actuator on 9084 is OAuth2-guarded (ADR-19 R6). No TLS
  until the ALB.
- The backlog `count(*)` is O (backlog); the 10s refresh bounds the cost. Flyway V3, the advisory lock and rollback
  on interrupt are not yet tested against real PostgreSQL (Testcontainers IT pending).
- Compose runs every service as the shared `rpe` user; least privilege (`ingest_role`) applies to k8s and ECS only.

## Reversal Cost

MEDIUM. A new service, an inbox table and an exposed surface; detection is untouched.

## References

- Razorpay docs: webhook validation and testing; webhook best practices (signature, event id, ordering, retries).

## Changelog

| Version | Date       | Author | Description                                                                                                            |
|---------|------------|--------|------------------------------------------------------------------------------------------------------------------------|
| 1.0.0   | 2026-11-21 | @amit  | Initial — PROPOSED.                                                                                                    |
| 1.1.0   | 2026-11-30 | @amit  | ACCEPTED. Verified on compose; poller mechanics (item 9), V2 CHECK, best-effort wording, residual risks reconciled.    |
| 1.2.0   | 2026-12-01 | @amit  | Edge hardening: body cap, management port, platform request threads, Hikari timeout (item 10); residual risks updated. |
| 1.3.0   | 2026-12-05 | @amit  | Metrics and trace propagation (item 11); actuator described as OAuth2-guarded; stale residual risks removed.           |
| 1.4.0   | 2026-12-06 | @amit  | Integration tests on real PostgreSQL (item 12); interrupt-rollback and V3 residual risks closed.                       |
| 1.5.0   | 2026-12-06 | @amit  | Infra wiring: ingest_role script, Kafka principal, explicit pool size (item 13).                                       |