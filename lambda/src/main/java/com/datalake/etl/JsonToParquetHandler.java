package com.datalake.etl;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.S3Event;
import com.amazonaws.services.lambda.runtime.events.models.s3.S3EventNotification.S3EventNotificationRecord;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * AWS Lambda handler triggered by S3 ObjectCreated events on raw NDJSON audit log files.
 * Converts each valid NDJSON object into a SNAPPY-compressed Apache Parquet object in the
 * processed Data Lake bucket while preserving Hive-style partition paths.
 */
public class JsonToParquetHandler implements RequestHandler<S3Event, String> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonToParquetHandler.class);
    private static final String SCHEMA_RESOURCE = "/avro/audit_event.avsc";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final S3Client s3Client;
    private final String processedBucket;
    private final Schema avroSchema;

    public JsonToParquetHandler() {
        this(buildDefaultS3Client(), resolveProcessedBucket());
    }

    public JsonToParquetHandler(S3Client s3Client, String processedBucket) {
        this.s3Client = s3Client;
        this.processedBucket = processedBucket;
        this.avroSchema = loadSchema();
    }

    @Override
    public String handleRequest(S3Event event, Context context) {
        if (event == null || event.getRecords() == null || event.getRecords().isEmpty()) {
            return summaryJson(0, 0, 0);
        }

        int processedFiles = 0;
        int totalRecords = 0;
        int skippedMalformed = 0;

        for (S3EventNotificationRecord record : event.getRecords()) {
            String sourceBucket = record.getS3().getBucket().getName();
            String rawKey = URLDecoder.decode(
                    record.getS3().getObject().getKey(), StandardCharsets.UTF_8);

            if (!rawKey.endsWith(".json")) {
                LOG.info("Skipping non-JSON object key: {}", rawKey);
                continue;
            }
            Long size = record.getS3().getObject().getSizeAsLong();
            if (size != null && size == 0L) {
                LOG.info("Skipping zero-byte marker object: {}", rawKey);
                continue;
            }

            ConversionStats stats = convertObjectToParquet(sourceBucket, rawKey);
            if (stats.validRecords > 0) {
                processedFiles++;
            }
            totalRecords += stats.validRecords;
            skippedMalformed += stats.malformedRecords;
        }

        return summaryJson(processedFiles, totalRecords, skippedMalformed);
    }

    ConversionStats convertObjectToParquet(String sourceBucket, String sourceKey) {
        String targetKey = toParquetKey(sourceKey);
        Path tempDir = null;
        Path tempParquet = null;

        int validCount = 0;
        int malformedCount = 0;

        try (ResponseInputStream<GetObjectResponse> s3Object = s3Client.getObject(
                     GetObjectRequest.builder().bucket(sourceBucket).key(sourceKey).build());
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(s3Object, StandardCharsets.UTF_8))) {

            tempDir = Files.createTempDirectory("audit-parquet-");
            tempParquet = tempDir.resolve(UUID.randomUUID() + ".parquet");

            Configuration hadoopConf = new Configuration();
            org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(tempParquet.toUri());

            try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(
                            HadoopOutputFile.fromPath(hadoopPath, hadoopConf))
                    .withSchema(avroSchema)
                    .withCompressionCodec(CompressionCodecName.SNAPPY)
                    .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                    .withConf(hadoopConf)
                    .build()) {

                String line;
                while ((line = reader.readLine()) != null) {
                    String trimmed = line.trim();
                    if (trimmed.isEmpty()) {
                        continue;
                    }
                    try {
                        GenericRecord avroRecord = parseJsonLine(trimmed);
                        writer.write(avroRecord);
                        validCount++;
                    } catch (Exception ex) {
                        malformedCount++;
                        LOG.warn("Skipping malformed audit record in {}: {}", sourceKey, ex.getMessage());
                    }
                }
            }

            if (validCount == 0) {
                LOG.info("No valid records found in s3://{}/{}; skipping Parquet upload.", sourceBucket, sourceKey);
                return new ConversionStats(0, malformedCount);
            }

            byte[] parquetBytes = Files.readAllBytes(tempParquet);
            s3Client.putObject(
                    PutObjectRequest.builder()
                            .bucket(processedBucket)
                            .key(targetKey)
                            .contentType("application/vnd.apache.parquet")
                            .build(),
                    RequestBody.fromBytes(parquetBytes));

            LOG.info("Converted s3://{}/{} ({} records) -> s3://{}/{}",
                    sourceBucket, sourceKey, validCount, processedBucket, targetKey);
            return new ConversionStats(validCount, malformedCount);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed converting s3://" + sourceBucket + "/" + sourceKey, ex);
        } finally {
            cleanupTempFiles(tempParquet, tempDir);
        }
    }

    private GenericRecord parseJsonLine(String jsonLine) throws IOException {
        JsonNode root = MAPPER.readTree(jsonLine);
        if (!root.isObject()) {
            throw new IllegalArgumentException("Expected JSON object");
        }

        GenericRecord record = new GenericData.Record(avroSchema);
        record.put("event_id", requireText(root, "event_id", "eventId"));
        record.put("timestamp", requireText(root, "timestamp", "timestamp"));
        record.put("user_id", requireText(root, "user_id", "userId"));
        record.put("action", requireText(root, "action", "action"));
        record.put("resource", requireText(root, "resource", "resource"));
        record.put("status", requireText(root, "status", "status"));

        record.put("schema_version", optionalText(root, "schema_version", "schemaVersion"));
        record.put("correlation_id", optionalText(root, "correlation_id", "correlationId"));
        record.put("source_ip", optionalText(root, "source_ip", "sourceIp"));
        record.put("duration_ms", optionalLong(root, "duration_ms", "durationMs"));

        Map<String, String> metadata = new LinkedHashMap<>();
        JsonNode metaNode = root.get("metadata");
        if (metaNode != null && metaNode.isObject()) {
            Map<String, Object> rawMeta = MAPPER.convertValue(metaNode, MAP_TYPE);
            for (Map.Entry<String, Object> entry : rawMeta.entrySet()) {
                if (entry.getValue() != null) {
                    metadata.put(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
        }
        record.put("metadata", metadata);
        return record;
    }

    static String toParquetKey(String rawKey) {
        if (rawKey.endsWith(".json")) {
            return rawKey.substring(0, rawKey.length() - 5) + ".parquet";
        }
        return rawKey + ".parquet";
    }

    private static String requireText(JsonNode root, String primary, String fallback) {
        String value = optionalText(root, primary, fallback);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required field: " + primary);
        }
        return value;
    }

    private static String optionalText(JsonNode root, String primary, String fallback) {
        JsonNode node = root.hasNonNull(primary) ? root.get(primary) : root.get(fallback);
        return (node != null && !node.isNull()) ? node.asText() : null;
    }

    private static Long optionalLong(JsonNode root, String primary, String fallback) {
        JsonNode node = root.hasNonNull(primary) ? root.get(primary) : root.get(fallback);
        return (node != null && node.isNumber()) ? node.asLong() : null;
    }

    private static void cleanupTempFiles(Path tempParquet, Path tempDir) {
        try {
            if (tempParquet != null) {
                Files.deleteIfExists(tempParquet);
            }
            if (tempDir != null) {
                Files.deleteIfExists(tempDir);
            }
        } catch (IOException ex) {
            LOG.warn("Unable to clean up temporary Parquet files: {}", ex.getMessage());
        }
    }

    private static Schema loadSchema() {
        try (var stream = JsonToParquetHandler.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (stream == null) {
                throw new IllegalStateException("Missing Avro schema resource: " + SCHEMA_RESOURCE);
            }
            return new Schema.Parser().parse(stream);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to load Avro schema", ex);
        }
    }

    private static String resolveProcessedBucket() {
        String bucket = System.getenv("PROCESSED_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            return "audit-datalake-dev-data-lake-processed";
        }
        return bucket;
    }

    private static S3Client buildDefaultS3Client() {
        String region = System.getenv().getOrDefault("AWS_REGION", "us-east-1");
        String endpoint = System.getenv("AWS_ENDPOINT_URL");
        boolean pathStyle = Boolean.parseBoolean(System.getenv().getOrDefault("S3_PATH_STYLE_ACCESS", "false"));

        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(region))
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(pathStyle)
                        .build());

        if (endpoint != null && !endpoint.isBlank()) {
            builder.endpointOverride(URI.create(endpoint));
            String accessKey = System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "test");
            String secretKey = System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "test");
            builder.credentialsProvider(StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(accessKey, secretKey)));
        } else {
            builder.credentialsProvider(DefaultCredentialsProvider.create());
        }
        return builder.build();
    }

    private static String summaryJson(int processedFiles, int totalRecords, int skippedMalformed) {
        return String.format(
                "{\"processedFiles\":%d,\"totalRecords\":%d,\"skippedMalformed\":%d}",
                processedFiles, totalRecords, skippedMalformed);
    }

    record ConversionStats(int validRecords, int malformedRecords) {}
}
