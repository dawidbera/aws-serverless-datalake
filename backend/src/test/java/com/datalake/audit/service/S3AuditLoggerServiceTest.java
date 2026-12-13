package com.datalake.audit.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datalake.audit.config.DataLakeS3Properties;
import com.datalake.audit.model.AuditEvent;
import com.datalake.audit.model.IngestionResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

class S3AuditLoggerServiceTest {

    private S3Client s3Client;
    private S3AuditLoggerService service;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());

        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        DataLakeS3Properties props = new DataLakeS3Properties(
                "test-raw-bucket", "audit-logs", "us-east-1", "http://localhost:4566", true, "test", "test");
        service = new S3AuditLoggerService(s3Client, props, objectMapper);
    }

    @Test
    void buildPartitionedKeyFormatsHivePartitions() {
        String key = service.buildPartitionedKey(
                LocalDate.of(2026, 12, 13),
                Instant.parse("2026-12-13T10:15:30Z"),
                "12345678-abcd-ef00-0000-000000000000");

        assertThat(key).isEqualTo("audit-logs/year=2026/month=12/day=13/audit-20261213T101530Z-12345678.json");
    }

    @Test
    void logBatchGroupsByPartitionDateAndSerializesEvolvingNdjson() throws Exception {
        AuditEvent baseline = new AuditEvent(
                "evt-1",
                Instant.parse("2026-12-12T23:50:00Z"),
                "alice",
                "LOGIN",
                "/api/auth",
                "SUCCESS",
                "1.0",
                null,
                null,
                null,
                Map.of("region", "us-east-1"));

        AuditEvent evolved = new AuditEvent(
                "evt-2",
                Instant.parse("2026-12-13T01:10:00Z"),
                "bob",
                "EXPORT_DATA",
                "/api/reports",
                "SUCCESS",
                "2.0",
                "corr-abc",
                "10.0.1.5",
                128L,
                Map.of("region", "us-east-1", "format", "csv"));

        IngestionResult result = service.logBatch(List.of(baseline, evolved));

        assertThat(result.bucket()).isEqualTo("test-raw-bucket");
        assertThat(result.eventCount()).isEqualTo(2);
        assertThat(result.keys()).hasSize(2);
        assertThat(result.keys().get(0)).startsWith("audit-logs/year=2026/month=12/day=12/");
        assertThat(result.keys().get(1)).startsWith("audit-logs/year=2026/month=12/day=13/");

        ArgumentCaptor<PutObjectRequest> reqCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        ArgumentCaptor<RequestBody> bodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
        verify(s3Client, times(2)).putObject(reqCaptor.capture(), bodyCaptor.capture());

        String secondPayload = new String(
                bodyCaptor.getAllValues().get(1).contentStreamProvider().newStream().readAllBytes(),
                StandardCharsets.UTF_8);
        String[] lines = secondPayload.strip().split("\n");
        assertThat(lines).hasSize(1);

        JsonNode node = objectMapper.readTree(lines[0]);
        assertThat(node.get("event_id").asText()).isEqualTo("evt-2");
        assertThat(node.get("user_id").asText()).isEqualTo("bob");
        assertThat(node.get("schema_version").asText()).isEqualTo("2.0");
        assertThat(node.get("correlation_id").asText()).isEqualTo("corr-abc");
        assertThat(node.get("source_ip").asText()).isEqualTo("10.0.1.5");
        assertThat(node.get("duration_ms").asLong()).isEqualTo(128L);
    }

    @Test
    void generateSyntheticEventsWritesValidNdjsonBatch() throws Exception {
        IngestionResult result = service.generateSyntheticEvents(10);

        assertThat(result.eventCount()).isEqualTo(10);
        assertThat(result.eventIds()).hasSize(10);
        assertThat(result.keys()).isNotEmpty();

        ArgumentCaptor<RequestBody> bodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
        verify(s3Client, org.mockito.Mockito.atLeastOnce()).putObject(any(PutObjectRequest.class), bodyCaptor.capture());

        int totalLines = 0;
        for (RequestBody body : bodyCaptor.getAllValues()) {
            String content = new String(
                    body.contentStreamProvider().newStream().readAllBytes(),
                    StandardCharsets.UTF_8);
            totalLines += content.strip().split("\n").length;
        }
        assertThat(totalLines).isEqualTo(10);
    }

    @Test
    void isS3ReachableReturnsTrueWhenHeadBucketSucceeds() {
        when(s3Client.headBucket(any(HeadBucketRequest.class)))
                .thenReturn(HeadBucketResponse.builder().build());

        assertThat(service.isS3Reachable()).isTrue();
    }
}
