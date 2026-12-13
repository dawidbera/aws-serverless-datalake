package com.datalake.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.amazonaws.services.lambda.runtime.events.S3Event;
import com.amazonaws.services.lambda.runtime.events.models.s3.S3EventNotification;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

class JsonToParquetHandlerTest {

    @Test
    void convertsEvolvingNdjsonToSnappyParquetAndPreservesHivePartitions() throws Exception {
        S3Client s3Client = mock(S3Client.class);
        String ndjson = String.join("\n",
                "{\"event_id\":\"e1\",\"timestamp\":\"2026-12-13T10:00:00Z\",\"user_id\":\"alice\",\"action\":\"LOGIN\",\"resource\":\"/auth\",\"status\":\"SUCCESS\",\"schema_version\":\"1.0\",\"metadata\":{\"client\":\"web\"}}",
                "{malformed-json-line",
                "{\"event_id\":\"e2\",\"timestamp\":\"2026-12-13T10:05:00Z\",\"user_id\":\"bob\",\"action\":\"EXPORT_DATA\",\"resource\":\"/reports\",\"status\":\"SUCCESS\",\"schema_version\":\"2.0\",\"correlation_id\":\"corr-9\",\"source_ip\":\"10.0.0.4\",\"duration_ms\":142,\"metadata\":{\"format\":\"parquet\"}}"
        ) + "\n";

        ResponseInputStream<GetObjectResponse> responseStream = new ResponseInputStream<>(
                GetObjectResponse.builder().build(),
                AbortableInputStream.create(new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8))));
        when(s3Client.getObject(any(GetObjectRequest.class))).thenReturn(responseStream);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());

        JsonToParquetHandler handler = new JsonToParquetHandler(s3Client, "processed-bucket");
        S3Event s3Event = createS3Event(
                "raw-bucket",
                "audit-logs/year%3D2026/month%3D12/day%3D13/audit-batch.json",
                (long) ndjson.length());

        String summary = handler.handleRequest(s3Event, null);
        assertThat(summary).isEqualTo("{\"processedFiles\":1,\"totalRecords\":2,\"skippedMalformed\":1}");

        ArgumentCaptor<PutObjectRequest> putCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        ArgumentCaptor<RequestBody> bodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
        verify(s3Client).putObject(putCaptor.capture(), bodyCaptor.capture());

        assertThat(putCaptor.getValue().bucket()).isEqualTo("processed-bucket");
        assertThat(putCaptor.getValue().key())
                .isEqualTo("audit-logs/year=2026/month=12/day=13/audit-batch.parquet");

        byte[] parquetBytes = bodyCaptor.getValue().contentStreamProvider().newStream().readAllBytes();
        Path tempOut = Files.createTempFile("verify-", ".parquet");
        try {
            Files.write(tempOut, parquetBytes);
            List<GenericRecord> records = readParquet(tempOut);

            assertThat(records).hasSize(2);
            GenericRecord first = records.get(0);
            assertThat(first.get("event_id").toString()).isEqualTo("e1");
            assertThat(first.get("user_id").toString()).isEqualTo("alice");
            assertThat(first.get("correlation_id")).isNull();

            GenericRecord second = records.get(1);
            assertThat(second.get("event_id").toString()).isEqualTo("e2");
            assertThat(second.get("schema_version").toString()).isEqualTo("2.0");
            assertThat(second.get("correlation_id").toString()).isEqualTo("corr-9");
            assertThat(second.get("source_ip").toString()).isEqualTo("10.0.0.4");
            assertThat(second.get("duration_ms")).isEqualTo(142L);
            @SuppressWarnings("unchecked")
            Map<Object, Object> meta = (Map<Object, Object>) second.get("metadata");
            assertThat(meta.keySet().stream().map(Object::toString)).contains("format");
        } finally {
            Files.deleteIfExists(tempOut);
        }
    }

    @Test
    void skipsNonJsonAndZeroByteObjects() {
        S3Client s3Client = mock(S3Client.class);
        JsonToParquetHandler handler = new JsonToParquetHandler(s3Client, "processed-bucket");

        S3Event nonJsonEvent = createS3Event("raw-bucket", "audit-logs/year=2026/_SUCCESS", 0L);
        assertThat(handler.handleRequest(nonJsonEvent, null))
                .isEqualTo("{\"processedFiles\":0,\"totalRecords\":0,\"skippedMalformed\":0}");

        S3Event emptyJsonEvent = createS3Event("raw-bucket", "audit-logs/empty.json", 0L);
        assertThat(handler.handleRequest(emptyJsonEvent, null))
                .isEqualTo("{\"processedFiles\":0,\"totalRecords\":0,\"skippedMalformed\":0}");

        verify(s3Client, never()).getObject(any(GetObjectRequest.class));
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    private static List<GenericRecord> readParquet(Path parquetFile) throws Exception {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(parquetFile.toUri());
        List<GenericRecord> results = new ArrayList<>();
        try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(
                HadoopInputFile.fromPath(path, conf)).withConf(conf).build()) {
            GenericRecord rec;
            while ((rec = reader.read()) != null) {
                results.add(rec);
            }
        }
        return results;
    }

    private static S3Event createS3Event(String bucketName, String key, long size) {
        S3EventNotification.S3BucketEntity bucket =
                new S3EventNotification.S3BucketEntity(bucketName, null, "arn:aws:s3:::" + bucketName);
        S3EventNotification.S3ObjectEntity obj =
                new S3EventNotification.S3ObjectEntity(key, size, "etag", "v1", "seq");
        S3EventNotification.S3Entity s3 =
                new S3EventNotification.S3Entity("cfg", bucket, obj, "1.0");
        S3EventNotification.S3EventNotificationRecord record =
                new S3EventNotification.S3EventNotificationRecord(
                        "us-east-1", "ObjectCreated:Put", "aws:s3", "2026-12-13T10:00:00Z", "2.1",
                        null, null, s3, null);
        return new S3Event(List.of(record));
    }
}
