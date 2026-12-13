package com.datalake.audit.model;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

/**
 * Domain model representing an immutable audit event with optional evolving schema attributes.
 * Serializes using lowercase snake_case keys for Athena/Glue JSON SerDe compatibility while
 * accepting both camelCase and snake_case property names on REST ingestion.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AuditEvent(
        @JsonProperty("event_id")
        @JsonAlias({"eventId", "event_id"})
        String eventId,

        @JsonProperty("timestamp")
        Instant timestamp,

        @NotBlank(message = "userId must not be blank")
        @JsonProperty("user_id")
        @JsonAlias({"userId", "user_id"})
        String userId,

        @NotBlank(message = "action must not be blank")
        @JsonProperty("action")
        String action,

        @NotBlank(message = "resource must not be blank")
        @JsonProperty("resource")
        String resource,

        @NotBlank(message = "status must not be blank")
        @JsonProperty("status")
        String status,

        @JsonProperty("schema_version")
        @JsonAlias({"schemaVersion", "schema_version"})
        String schemaVersion,

        // Optional v2.0+ evolving schema fields
        @JsonProperty("correlation_id")
        @JsonAlias({"correlationId", "correlation_id"})
        String correlationId,

        @JsonProperty("source_ip")
        @JsonAlias({"sourceIp", "source_ip"})
        String sourceIp,

        @JsonProperty("duration_ms")
        @JsonAlias({"durationMs", "duration_ms"})
        Long durationMs,

        @JsonProperty("metadata")
        Map<String, String> metadata
) {
    /**
     * Fills defaults for eventId, timestamp, schemaVersion, and metadata when omitted by callers.
     */
    public AuditEvent withDefaults() {
        return new AuditEvent(
                (eventId == null || eventId.isBlank()) ? UUID.randomUUID().toString() : eventId,
                timestamp == null ? Instant.now() : timestamp,
                userId,
                action,
                resource,
                status,
                (schemaVersion == null || schemaVersion.isBlank()) ? "1.0" : schemaVersion,
                correlationId,
                sourceIp,
                durationMs,
                metadata == null ? Collections.emptyMap() : Map.copyOf(metadata)
        );
    }
}
