package com.datalake.audit.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

class S3ConfigTest {

    @Test
    void createsS3ClientWithLocalStackEndpoint() {
        S3Config config = new S3Config();
        DataLakeS3Properties props = new DataLakeS3Properties(
                "raw-bucket", "audit-logs", "us-east-1", "http://localhost:4566", true, "test", "test");

        try (S3Client client = config.s3Client(props)) {
            assertThat(client).isNotNull();
            assertThat(client.serviceClientConfiguration().endpointOverride())
                    .hasValueSatisfying(uri -> assertThat(uri.toString()).isEqualTo("http://localhost:4566"));
        }
    }
}
