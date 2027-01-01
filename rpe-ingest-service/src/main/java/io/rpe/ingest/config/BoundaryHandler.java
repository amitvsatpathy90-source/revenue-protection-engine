package io.rpe.ingest.config;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a code unit whose broad {@code catch (Exception)} is a deliberate last-line boundary (ADR-21).
 * Enforced by {@code IngestArchTest}; per-service copy, no shared jar.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.CONSTRUCTOR, ElementType.TYPE})
public @interface BoundaryHandler {
    /**
     * Why a broad catch is correct at this boundary.
     */
    String value();
}
