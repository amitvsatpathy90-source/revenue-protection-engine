package io.rpe.triage.service;

import io.rpe.triage.agent.LlmResilience;
import io.rpe.triage.agent.RagRetrievalClient;
import io.rpe.triage.agent.TriageAgent;
import io.rpe.triage.agent.TriageAgentException;
import io.rpe.triage.config.TriageProperties;
import io.rpe.triage.domain.PaymentAlert;
import io.rpe.triage.domain.TriagedAlertMessage;
import io.rpe.triage.inbox.TriageInbox;
import io.rpe.triage.rag.TriageVectorRepository.RetrievedChunk;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.rpe.triage.config.BoundaryHandler;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Orchestrates the ordering invariant (the triage agent design discipline) — "the one
 * that costs money when wrong":
 *
 * <pre>
 * consume → inbox INSERT ON CONFLICT DO NOTHING (alert_id)
 *         → conflict? → skip, done (NO LLM spend on redelivery)
 *         → LLM agent loop  (any failure ⇒ degraded verdict, never a throw upward)
 *         → publish verdict (confirmed)
 *         → UPDATE triaged_alerts
 * </pre>
 * <p>
 * Failure semantics: publish/mark failures leave the row PENDING_TRIAGE; the sweep
 * re-emits a DEGRADED verdict later. The LLM is never re-called for such rows.
 * This method never throws for LLM-path reasons — alerts are never dropped or
 * delayed indefinitely by LLM unavailability (ADR-15 §3.7).
 */
@Service
public class TriageService {

    private static final Logger log = LoggerFactory.getLogger(TriageService.class);

    private final TriageInbox inbox;
    private final TriageAgent agent;
    private final DegradedTriageFallback fallback;
    private final TriagedVerdictPublisher publisher;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final TriageVerdictMetrics verdictMetrics;
    private final TriageProperties props;
    private final RagRetrievalClient ragRetrievalClient;
    private final LlmResilience llmResilience;

    public TriageService(
            TriageInbox inbox,
            TriageAgent agent,
            DegradedTriageFallback fallback,
            TriagedVerdictPublisher publisher,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            TriageProperties props,
            RagRetrievalClient ragRetrievalClient,
            LlmResilience llmResilience) {
        this.inbox = inbox;
        this.agent = agent;
        this.fallback = fallback;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.verdictMetrics = new TriageVerdictMetrics(meterRegistry);
        this.props = props;
        this.ragRetrievalClient = ragRetrievalClient;
        this.llmResilience = llmResilience;
    }

    @BoundaryHandler("triage-message-boundary: LLM failure ⇒ degraded verdict; publish/mark failure ⇒ leave PENDING_TRIAGE for the sweep; never propagate to the consumer")
    public void process(PaymentAlert alert) {
        // Inbox BEFORE the LLM call — reversing this turns every redelivery into
        // duplicate spend. UUIDv5 alert_id makes the conflict check exact (ADR-13).
        boolean inserted = inbox.tryInsert(alert.alertId(), alert.accountId(), alert.ruleName());
        if (!inserted) {
            meterRegistry.counter("triage.inbox.duplicate").increment();
            log.debug("Duplicate delivery skipped alertId={}", alert.alertId());
            return;
        }

        // RAG fetch after inbox dedup, before the LLM call. Failure isolated from
        // the LLM try/catch below — a RAG miss must never look like an LLM failure.
        List<RetrievedChunk> ragContext = fetchRagContext(alert);
        boolean ragContextUsed = !ragContext.isEmpty();

        TriagedAlertMessage verdict;
        try {
            verdict = agent.triage(alert, ragContext);
        } catch (Exception e) {
            String reason = e instanceof TriageAgentException tae
                    ? tae.reason()
                    : "unexpected:" + e.getClass().getSimpleName();
            Throwable root = e;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }

            // Outcome, root exception class, alert_id only; never message bodies
            log.warn("LLM triage degraded alertId={} reason={} cause={}",
                    alert.alertId(), reason, root.getClass().getSimpleName());
            verdict = fallback.degraded(alert, reason, props.promptVersion(), ragContextUsed);
        }

        try {
            // Publish (confirmed) THEN mark — a crash here leaves PENDING_TRIAGE for
            // the sweep. Mark-then-publish would silently lose the verdict forever.
            publisher.publish(verdict);
            inbox.markTriaged(
                    alert.alertId(),
                    verdict.triageStatus(),
                    verdict.severity().name(),
                    objectMapper.writeValueAsString(verdict),
                    verdict.promptVersion());
            verdictMetrics.record(verdict.triageStatus(), verdict.degradedReason());
            log.info("Triaged alertId={} status={} severity={} rounds={}",
                    alert.alertId(), verdict.triageStatus(), verdict.severity(), verdict.toolRounds());
        } catch (Exception e) {
            // Row stays PENDING_TRIAGE — sweep emits a degraded verdict later.
            // Offset is still committed: the inbox row prevents duplicate LLM spend
            // on redelivery, and the sweep guarantees a verdict is eventually emitted.
            verdictMetrics.record(TriageVerdictMetrics.PUBLISH_FAILED, verdict.degradedReason());
            log.error("Verdict publish/mark failed alertId={} — left PENDING_TRIAGE for sweep",
                    alert.alertId(), e);
        }
    }

    /**
     * Best-effort RAG (ADR-30 D3: exact rule_name lookup, no embedding call).
     * Skipped unconditionally when the chat CB is open.
     */
    private List<RetrievedChunk> fetchRagContext(PaymentAlert alert) {
        if (llmResilience.circuitBreaker().getState() == CircuitBreaker.State.OPEN) {
            return List.of();
        }
        try {
            // Fixed-field key only, never raw alert free-text (ADR-30).
            return ragRetrievalClient.retrieveByRule(alert.ruleName(), props.rag().retrieval().topK());
        } catch (TriageAgentException e) {
            // RAG failure degrades to unaugmented, never fails triage
            log.debug("RAG context unavailable, proceeding unaugmented alertId={}: {}",
                    alert.alertId(), e.getMessage());
            return List.of();
        }
    }
}
