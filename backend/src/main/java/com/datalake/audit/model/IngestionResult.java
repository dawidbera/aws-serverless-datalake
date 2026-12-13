package com.datalake.audit.model;

import java.util.List;

/**
 * Summary returned after persisting one or more audit event batches to S3.
 */
public record IngestionResult(
        String bucket,
        List<String> keys,
        int eventCount,
        List<String> eventIds
) {
}
