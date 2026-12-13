package com.datalake.audit.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.datalake.audit.config.DataLakeS3Properties;
import com.datalake.audit.model.IngestionResult;
import com.datalake.audit.service.S3AuditLoggerService;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AuditLogController.class)
@EnableConfigurationProperties(DataLakeS3Properties.class)
@TestPropertySource(properties = {
        "datalake.s3.raw-bucket=test-raw-bucket",
        "datalake.s3.prefix=audit-logs",
        "datalake.s3.region=us-east-1"
})
class AuditLogControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private S3AuditLoggerService auditLoggerService;

    @Test
    void ingestSingleAcceptsCamelCaseJsonAndReturnsCreated() throws Exception {
        when(auditLoggerService.logEvent(any()))
                .thenReturn(new IngestionResult(
                        "test-raw-bucket",
                        List.of("audit-logs/year=2026/month=12/day=13/audit-1.json"),
                        1,
                        List.of("evt-100")));

        mockMvc.perform(post("/api/v1/audit-logs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "userId": "alice",
                                  "action": "LOGIN",
                                  "resource": "/api/auth",
                                  "status": "SUCCESS",
                                  "schemaVersion": "1.0"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.bucket").value("test-raw-bucket"))
                .andExpect(jsonPath("$.eventCount").value(1));
    }

    @Test
    void ingestSingleRejectsBlankRequiredFields() throws Exception {
        mockMvc.perform(post("/api/v1/audit-logs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "userId": "",
                                  "action": "LOGIN",
                                  "resource": "/api/auth",
                                  "status": "SUCCESS"
                                }
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void ingestBatchReturnsCreated() throws Exception {
        when(auditLoggerService.logBatch(anyList()))
                .thenReturn(new IngestionResult(
                        "test-raw-bucket",
                        List.of("audit-logs/year=2026/month=12/day=13/audit-batch.json"),
                        2,
                        List.of("evt-1", "evt-2")));

        mockMvc.perform(post("/api/v1/audit-logs/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                [
                                  {"userId": "alice", "action": "LOGIN", "resource": "/r1", "status": "SUCCESS"},
                                  {"userId": "bob", "action": "READ_REPORT", "resource": "/r2", "status": "SUCCESS"}
                                ]
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.eventCount").value(2));
    }

    @Test
    void generateEndpointTriggersSyntheticGeneration() throws Exception {
        when(auditLoggerService.generateSyntheticEvents(anyInt()))
                .thenReturn(new IngestionResult(
                        "test-raw-bucket",
                        List.of("audit-logs/year=2026/month=12/day=13/audit-gen.json"),
                        5,
                        List.of("1", "2", "3", "4", "5")));

        mockMvc.perform(post("/api/v1/audit-logs/generate").param("count", "5"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.eventCount").value(5));
    }

    @Test
    void healthEndpointReturnsUpWhenS3Reachable() throws Exception {
        when(auditLoggerService.isS3Reachable()).thenReturn(true);

        mockMvc.perform(get("/api/v1/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.s3Reachable").value(true));
    }
}
