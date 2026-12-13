package com.datalake.audit.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties binding Data Lake S3 settings for AWS and LocalStack.
 */
@ConfigurationProperties(prefix = "datalake.s3")
public record DataLakeS3Properties(
        String rawBucket,
        String prefix,
        String region,
        String endpoint,
        boolean pathStyleAccess,
        String accessKey,
        String secretKey
) {
    public DataLakeS3Properties {
        if (prefix == null || prefix.isBlank()) {
            prefix = "audit-logs";
        }
        if (region == null || region.isBlank()) {
            region = "us-east-1";
        }
    }
}
