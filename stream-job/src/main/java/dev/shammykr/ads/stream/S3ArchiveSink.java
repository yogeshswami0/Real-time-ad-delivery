package dev.shammykr.ads.stream;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.BucketAlreadyOwnedByYouException;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;

/**
 * Archives raw events, exactly as they were read from Kafka, to S3 as newline-delimited JSON.
 *
 * <p>Each writer keeps one buffer per topic and uploads it as one object when it holds
 * {@code maxEvents} events, when its oldest event is {@code maxAgeMillis} old (checked on write), and
 * on every checkpoint. Flushing on checkpoint makes the archive at-least-once: after a failure,
 * events since the last checkpoint are re-read and may appear in two objects. Object keys:
 *
 * <pre>raw/{topic}/dt=YYYY-MM-DD/hour=HH/part-{subtask}-{epochMillis}-{seq}.jsonl</pre>
 */
public class S3ArchiveSink implements Sink<AdEvent> {

    private static final Logger log = LoggerFactory.getLogger(S3ArchiveSink.class);
    private static final DateTimeFormatter PARTITION =
            DateTimeFormatter.ofPattern("'dt='yyyy-MM-dd'/hour='HH").withZone(ZoneOffset.UTC);

    private final String endpoint;
    private final String region;
    private final String bucket;
    private final int maxEvents;
    private final long maxAgeMillis;

    public S3ArchiveSink(String endpoint, String region, String bucket, int maxEvents, long maxAgeMillis) {
        this.endpoint = endpoint;
        this.region = region;
        this.bucket = bucket;
        this.maxEvents = maxEvents;
        this.maxAgeMillis = maxAgeMillis;
    }

    @Override
    public SinkWriter<AdEvent> createWriter(WriterInitContext context) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(region))
                .httpClient(UrlConnectionHttpClient.create());
        if (endpoint != null && !endpoint.isBlank()) {
            // LocalStack: custom endpoint, path-style URLs and dummy credentials.
            builder.endpointOverride(URI.create(endpoint))
                    .forcePathStyle(true)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")));
        }
        S3Client s3 = builder.build();
        ensureBucket(s3);
        return new Writer(s3, context.getTaskInfo().getIndexOfThisSubtask());
    }

    private void ensureBucket(S3Client s3) {
        try {
            s3.headBucket(b -> b.bucket(bucket));
        } catch (NoSuchBucketException e) {
            try {
                s3.createBucket(b -> b.bucket(bucket));
                log.info("Created bucket {}", bucket);
            } catch (BucketAlreadyOwnedByYouException raced) {
                // Another subtask created it first.
            }
        }
    }

    private static final class Buffer {
        final StringBuilder lines = new StringBuilder(1 << 20);
        int count;
        long firstEventWallClock;
    }

    private final class Writer implements SinkWriter<AdEvent> {
        private final S3Client s3;
        private final int subtask;
        private final Map<String, Buffer> buffers = new HashMap<>();
        private long sequence;

        Writer(S3Client s3, int subtask) {
            this.s3 = s3;
            this.subtask = subtask;
        }

        @Override
        public void write(AdEvent event, Context context) throws IOException {
            Buffer buf = buffers.computeIfAbsent(event.topic, t -> new Buffer());
            long now = System.currentTimeMillis();
            if (buf.count == 0) {
                buf.firstEventWallClock = now;
            }
            buf.lines.append(event.raw).append('\n');
            buf.count++;
            if (buf.count >= maxEvents || now - buf.firstEventWallClock >= maxAgeMillis) {
                upload(event.topic, buf);
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            for (Map.Entry<String, Buffer> e : buffers.entrySet()) {
                if (e.getValue().count > 0) {
                    upload(e.getKey(), e.getValue());
                }
            }
        }

        private void upload(String topic, Buffer buf) throws IOException {
            String key = "raw/" + topic + "/" + PARTITION.format(Instant.ofEpochMilli(buf.firstEventWallClock))
                    + "/part-" + subtask + "-" + buf.firstEventWallClock + "-" + String.format("%06d", sequence++)
                    + ".jsonl";
            byte[] body = buf.lines.toString().getBytes(StandardCharsets.UTF_8);
            try {
                s3.putObject(r -> r.bucket(bucket).key(key).contentType("application/x-ndjson"),
                        RequestBody.fromBytes(body));
            } catch (SdkException e) {
                // Fail the task: Flink restarts from the last checkpoint and the events are re-read.
                throw new IOException("failed to upload s3://" + bucket + "/" + key, e);
            }
            buf.lines.setLength(0);
            buf.count = 0;
        }

        @Override
        public void close() {
            s3.close();
        }
    }
}
