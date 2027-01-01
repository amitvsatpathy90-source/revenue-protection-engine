package io.rpe.triage.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.rpe.triage.domain.TriagedAlertMessage;

import java.util.List;
import java.util.Set;

/**
 * Single registration point for {@code triage.verdicts}, so tag keys never diverge.
 */
final class TriageVerdictMetrics {

    static final String NAME = "triage.verdicts";
    static final String PUBLISH_FAILED = "PUBLISH_FAILED";
    static final String SWEEP_REASON = "stale-pending-sweep";

    // Closed set: exception text must never become a label value
    static final Set<String> REASONS = Set.of(
            "none", "circuit-open", "rate-limited", "bulkhead-full", "timeout", "llm-error",
            "schema-validation", "round-budget-exhausted", "alert-serialization",
            "empty-completion", "empty-chat-response", SWEEP_REASON, "unexpected", "other");

    private final MeterRegistry registry;

    TriageVerdictMetrics(MeterRegistry registry) {
        this.registry = registry;
        // Zero-valued series let increase() see the first event
        for (String status : List.of(TriagedAlertMessage.STATUS_LLM_TRIAGED,
                TriagedAlertMessage.STATUS_DEGRADED_RULE_BASED, PUBLISH_FAILED)) {
            REASONS.forEach(reason -> counter(status, reason));
        }
    }

    /**
     * Counts one verdict outcome.
     *
     * @param status verdict status or {@code PUBLISH_FAILED}
     * @param degradedReason raw degraded reason, {@code null} for LLM verdicts
     */
    void record(String status, String degradedReason) {
        counter(status, normalize(degradedReason)).increment();
    }

    /**
     * Maps a raw degraded reason onto the bounded label set.
     *
     * @param raw degraded reason, may be {@code null}
     * @return a member of {@link #REASONS}
     */
    static String normalize(String raw) {
        if (raw == null) {
            return "none";
        }
        if (raw.startsWith("unexpected:")) {
            return "unexpected";
        }
        return REASONS.contains(raw) ? raw : "other";
    }

    private Counter counter(String status, String reason) {
        return registry.counter(NAME, "triage_status", status, "reason", reason);
    }
}
