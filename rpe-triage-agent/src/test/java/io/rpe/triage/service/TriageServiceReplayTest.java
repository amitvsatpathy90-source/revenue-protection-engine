package io.rpe.triage.service;

import io.rpe.triage.TriageTestSupport;
import io.rpe.triage.agent.LlmResilience;
import io.rpe.triage.agent.TriageAgent;
import io.rpe.triage.config.LlmResilienceConfig;
import io.rpe.triage.domain.PaymentAlert;
import io.rpe.triage.domain.TriagedAlertMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * §7 replay test — the ordering invariant "that costs money when wrong" (rules §2).
 * <p>
 * Redelivery of the same alert_id must NOT trigger a second LLM invocation: the inbox
 * INSERT ON CONFLICT runs before the agent loop, so a duplicate short-circuits. The
 * LLM-call counter on the stub model is the ground truth.
 */
class TriageServiceReplayTest {

    private final MeterRegistry registry = new SimpleMeterRegistry();
    private final ExecutorService vt = Executors.newVirtualThreadPerTaskExecutor();
    private final ObjectMapper objectMapper = TriageTestSupport.objectMapper();

    @AfterEach
    void tearDown() {
        vt.close();
    }

    private TriageService service(TriageTestSupport.StubChatModel model,
                                  TriageTestSupport.InMemoryInbox inbox,
                                  TriageTestSupport.CapturingPublisher publisher) {

        var props = TriageTestSupport.lenientProps();

        TriageAgent agent = TriageTestSupport.agent(model, props, registry, vt);

        // This file tests inbox-dedup only, not RAG. Force the chat CB open so
        // fetchRagContext() short-circuits before touching either RAG client —
        // null is safe ONLY because that CB-state check runs first in
        // TriageService.fetchRagContext(); if that ordering ever changes, this
        // NPEs instead of failing on a real assertion. Scratch meter registry,
        // not the test's `registry` — LlmResilienceConfig binds CB metrics
        // under the fixed name "llm", and this is a second, unrelated instance
        // from the one wired inside TriageTestSupport.agent() above (that one
        // stays CLOSED and actually serves the stub LLM call).
        LlmResilience ragGateClosedOff = new LlmResilienceConfig()
                .llmResilience(TriageTestSupport.lenientProps(), new SimpleMeterRegistry());
        ragGateClosedOff.circuitBreaker().transitionToOpenState();

        // null retrieval: chat CB open, RAG never reached
        return new TriageService(
                inbox, agent, new DegradedTriageFallback(props), publisher,
                objectMapper, registry, props, null, ragGateClosedOff);
    }

    @Test
    void redeliveryOfSameAlertInvokesLlmExactlyOnce() {
        var model = new TriageTestSupport.StubChatModel(TriageTestSupport.VALID_VERDICT_JSON);
        var inbox = new TriageTestSupport.InMemoryInbox();
        var publisher = new TriageTestSupport.CapturingPublisher();
        var service = service(model, inbox, publisher);

        PaymentAlert alert = TriageTestSupport.alert("velocity");

        service.process(alert);   // first delivery
        service.process(alert);   // redelivery — same alert_id
        service.process(alert);   // and again

        // The whole point: exactly one LLM call across all redeliveries.
        assertThat(model.calls.get()).isEqualTo(1);
        // And exactly one verdict published, marked LLM_TRIAGED.
        assertThat(publisher.published).hasSize(1);
        assertThat(publisher.published.getFirst().triageStatus())
                .isEqualTo(TriagedAlertMessage.STATUS_LLM_TRIAGED);
        assertThat(inbox.statusById).containsEntry(alert.alertId(), TriagedAlertMessage.STATUS_LLM_TRIAGED);
        // Duplicate deliveries are counted, not silently ignored.
        assertThat(registry.counter("triage.inbox.duplicate").count()).isEqualTo(2.0);
    }

    @Test
    void llmFailureIsCountedUnderItsReason() {
        var model = new TriageTestSupport.StubChatModel("not-json");
        var service = service(model, new TriageTestSupport.InMemoryInbox(),
                new TriageTestSupport.CapturingPublisher());

        service.process(TriageTestSupport.alert("velocity"));

        assertThat(registry.get("triage.verdicts")
                .tags("triage_status", TriagedAlertMessage.STATUS_DEGRADED_RULE_BASED,
                        "reason", "schema-validation")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void distinctAlertsEachInvokeTheLlmOnce() {
        var model = new TriageTestSupport.StubChatModel(TriageTestSupport.VALID_VERDICT_JSON);
        var inbox = new TriageTestSupport.InMemoryInbox();
        var publisher = new TriageTestSupport.CapturingPublisher();
        var service = service(model, inbox, publisher);

        service.process(TriageTestSupport.alert("velocity"));
        service.process(TriageTestSupport.alert("geo"));

        assertThat(model.calls.get()).isEqualTo(2);
        assertThat(publisher.published).hasSize(2);
    }

    @Test
    void publishFailureLeavesRowPendingForTheSweep() {
        var model = new TriageTestSupport.StubChatModel(TriageTestSupport.VALID_VERDICT_JSON);
        var inbox = new TriageTestSupport.InMemoryInbox();
        var publisher = new TriageTestSupport.CapturingPublisher();
        publisher.failNext = true;   // induce a publish failure after the LLM call
        var service = service(model, inbox, publisher);

        PaymentAlert alert = TriageTestSupport.alert("zscore");
        service.process(alert);

        // LLM was called, but the verdict never published → row stays PENDING_TRIAGE
        // for the sweep. Never lost, never silently dropped.
        assertThat(model.calls.get()).isEqualTo(1);
        assertThat(publisher.published).isEmpty();
        assertThat(inbox.statusById).containsEntry(alert.alertId(), "PENDING_TRIAGE");
        assertThat(registry.get("triage.verdicts")
                .tags("triage_status", "PUBLISH_FAILED", "reason", "none").counter().count())
                .isEqualTo(1.0);
    }
}
