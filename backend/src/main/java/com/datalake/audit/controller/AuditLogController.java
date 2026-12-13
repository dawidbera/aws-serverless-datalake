package com.datalake.audit.controller;

import com.datalake.audit.config.DataLakeS3Properties;
import com.datalake.audit.model.AuditEvent;
import com.datalake.audit.model.IngestionResult;
import com.datalake.audit.service.S3AuditLoggerService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST API for ingesting audit events, generating synthetic datasets, and checking S3 health.
 */
@RestController
@RequestMapping("/api/v1")
@Validated
public class AuditLogController {

    private final S3AuditLoggerService auditLoggerService;
    private final DataLakeS3Properties s3Properties;

    public AuditLogController(S3AuditLoggerService auditLoggerService, DataLakeS3Properties s3Properties) {
        this.auditLoggerService = auditLoggerService;
        this.s3Properties = s3Properties;
    }

    @PostMapping("/audit-logs")
    public ResponseEntity<IngestionResult> ingestSingle(@Valid @RequestBody AuditEvent event) {
        IngestionResult result = auditLoggerService.logEvent(event);
        return ResponseEntity.status(HttpStatus.CREATED).body(result);
    }

    @PostMapping("/audit-logs/batch")
    public ResponseEntity<IngestionResult> ingestBatch(
            @RequestBody @NotEmpty(message = "Batch must contain at least one event") List<@Valid AuditEvent> events) {
        IngestionResult result = auditLoggerService.logBatch(events);
        return ResponseEntity.status(HttpStatus.CREATED).body(result);
    }

    @PostMapping("/audit-logs/generate")
    public ResponseEntity<IngestionResult> generate(
            @RequestParam(name = "count", defaultValue = "25") @Min(1) @Max(5000) int count) {
        IngestionResult result = auditLoggerService.generateSyntheticEvents(count);
        return ResponseEntity.status(HttpStatus.CREATED).body(result);
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        boolean s3Reachable = auditLoggerService.isS3Reachable();
        Map<String, Object> body = Map.of(
                "status", s3Reachable ? "UP" : "DEGRADED",
                "s3Reachable", s3Reachable,
                "rawBucket", s3Properties.rawBucket()
        );
        return s3Reachable
                ? ResponseEntity.ok(body)
                : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(body);
    }
}
