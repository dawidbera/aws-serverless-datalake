package com.datalake.audit.service;

import com.datalake.audit.config.DataLakeS3Properties;
import com.datalake.audit.model.AuditEvent;
import com.datalake.audit.model.IngestionResult;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * Serializes audit events as Athena-compatible NDJSON and uploads them to Hive-partitioned S3 keys.
 */
@Service
public class S3AuditLoggerService {

    private static final DateTimeFormatter KEY_TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    private static final List<String> SAMPLE_USERS =
            List.of("alice", "bob", "charlie", "dana", "eve", "frank");
    private static final List<String> SAMPLE_ACTIONS =
            List.of("LOGIN", "READ_REPORT", "EXPORT_DATA", "UPDATE_POLICY", "DELETE_TOKEN", "QUERY_DATASET");
    private static final List<String> SAMPLE_RESOURCES =
            List.of("/api/reports/q4", "/api/users/profile", "/s3/datasets/sales", "/api/auth/token", "/api/policies/iam");
    private static final List<String> SAMPLE_STATUSES =
            List.of("SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "FAILURE");

    private final S3Client s3Client;
    private final DataLakeS3Properties properties;
    private final ObjectMapper ndjsonMapper;

    public S3AuditLoggerService(S3Client s3Client, DataLakeS3Properties properties, ObjectMapper objectMapper) {
        this.s3Client = s3Client;
        this.properties = properties;
        // Disable timestamps-as-numbers so Instant serializes as ISO-8601 strings for Glue/Athena
        this.ndjsonMapper = objectMapper.copy()
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(SerializationFeature.INDENT_OUTPUT);
    }

    /**
     * Persists a single audit event to S3.
     */
    public IngestionResult logEvent(AuditEvent event) {
        return logBatch(List.of(event));
    }

    /**
     * Normalizes, groups by UTC partition date, serializes as NDJSON, and uploads each batch to S3.
     */
    public IngestionResult logBatch(List<AuditEvent> events) {
        if (events == null || events.isEmpty()) {
            throw new IllegalArgumentException("events batch must not be empty");
        }

        List<AuditEvent> normalized = events.stream()
                .map(AuditEvent::withDefaults)
                .toList();

        // Group events by UTC calendar date so every S3 object lives under its matching Hive partition
        Map<LocalDate, List<AuditEvent>> byDate = normalized.stream()
                .collect(Collectors.groupingBy(
                        e -> LocalDate.ofInstant(e.timestamp(), ZoneOffset.UTC),
                        LinkedHashMap::new,
                        Collectors.toList()));

        List<String> uploadedKeys = new ArrayList<>();
        for (Map.Entry<LocalDate, List<AuditEvent>> entry : byDate.entrySet()) {
            String key = buildPartitionedKey(entry.getKey(), Instant.now(), UUID.randomUUID().toString());
            String ndjson = toNdjson(entry.getValue());

            PutObjectRequest request = PutObjectRequest.builder()
                    .bucket(properties.rawBucket())
                    .key(key)
                    .contentType("application/x-ndjson")
                    .build();

            s3Client.putObject(request, RequestBody.fromString(ndjson, StandardCharsets.UTF_8));
            uploadedKeys.add(key);
        }

        List<String> eventIds = normalized.stream().map(AuditEvent::eventId).toList();
        return new IngestionResult(properties.rawBucket(), uploadedKeys, normalized.size(), eventIds);
    }

    /**
     * Generates synthetic user activity events spanning v1.0 baseline and v2.0 evolved schemas.
     */
    public IngestionResult generateSyntheticEvents(int count) {
        if (count < 1 || count > 5000) {
            throw new IllegalArgumentException("count must be between 1 and 5000");
        }

        ThreadLocalRandom rng = ThreadLocalRandom.current();
        Instant now = Instant.now();
        List<AuditEvent> events = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            boolean evolvedSchema = (i % 2 == 1);
            String userId = SAMPLE_USERS.get(rng.nextInt(SAMPLE_USERS.size()));
            String action = SAMPLE_ACTIONS.get(rng.nextInt(SAMPLE_ACTIONS.size()));
            String resource = SAMPLE_RESOURCES.get(rng.nextInt(SAMPLE_RESOURCES.size()));
            String status = SAMPLE_STATUSES.get(rng.nextInt(SAMPLE_STATUSES.size()));
            // Spread events over the last 24 hours for realistic time-window Athena analytics
            Instant ts = now.minus(rng.nextLong(0, 24 * 60), ChronoUnit.MINUTES);

            Map<String, String> metadata = new LinkedHashMap<>();
            metadata.put("service", "audit-logger");
            metadata.put("region", properties.region());
            if ("FAILURE".equals(status)) {
                metadata.put("error_code", "AUTH_403");
            }

            AuditEvent event = new AuditEvent(
                    UUID.randomUUID().toString(),
                    ts,
                    userId,
                    action,
                    resource,
                    status,
                    evolvedSchema ? "2.0" : "1.0",
                    evolvedSchema ? "corr-" + UUID.randomUUID().toString().substring(0, 8) : null,
                    evolvedSchema ? "10.0." + rng.nextInt(1, 254) + "." + rng.nextInt(1, 254) : null,
                    evolvedSchema ? rng.nextLong(5, 450) : null,
                    metadata
            );
            events.add(event);
        }

        return logBatch(events);
    }

    /**
     * Verifies S3 bucket accessibility via HeadBucket.
     */
    public boolean isS3Reachable() {
        try {
            s3Client.headBucket(HeadBucketRequest.builder().bucket(properties.rawBucket()).build());
            return true;
        } catch (RuntimeException ex) {
            return false;
        }
    }

    /**
     * Builds a Hive-style S3 object key:
     * {@code <prefix>/year=YYYY/month=MM/day=DD/audit-<timestamp>-<shortUuid>.json}.
     */
    public String buildPartitionedKey(LocalDate partitionDate, Instant uploadTimestamp, String uuid) {
        String cleanPrefix = properties.prefix().replaceAll("^/+|/+$", "");
        String shortId = uuid.length() >= 8 ? uuid.substring(0, 8) : uuid;
        return String.format(
                "%s/year=%04d/month=%02d/day=%02d/audit-%s-%s.json",
                cleanPrefix,
                partitionDate.getYear(),
                partitionDate.getMonthValue(),
                partitionDate.getDayOfMonth(),
                KEY_TIMESTAMP_FORMAT.format(uploadTimestamp),
                shortId
        );
    }

    /**
     * Serializes events into newline-delimited JSON (one compact JSON object per line).
     */
    public String toNdjson(List<AuditEvent> events) {
        StringBuilder sb = new StringBuilder();
        for (AuditEvent event : events) {
            try {
                sb.append(ndjsonMapper.writeValueAsString(event)).append('\n');
            } catch (JsonProcessingException ex) {
                throw new IllegalStateException("Failed to serialize audit event " + event.eventId(), ex);
            }
        }
        return sb.toString();
    }
}
