package dev.shammykr.ads.stream;

import java.time.Duration;
import java.util.List;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Consumes impression and click events from Kafka and:
 *
 * <ol>
 *   <li>archives every raw event to S3 as newline-delimited JSON;</li>
 *   <li>drops duplicate event ids (keyed state with a TTL);</li>
 *   <li>counts impressions, clicks and spend in 1-minute event-time tumbling windows, per
 *       (campaign, variant) and per (experiment, variant);</li>
 *   <li>writes the window aggregates to Redis for the reporting API.</li>
 * </ol>
 *
 * Configuration comes from environment variables; see {@link #env(String, String)} call sites.
 */
public class AdEventsJob {

    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094");
        List<String> topics = List.of(env("IMPRESSIONS_TOPIC", "ad-impressions"), env("CLICKS_TOPIC", "ad-clicks"));
        Duration dedupTtl = Duration.ofMinutes(Long.parseLong(env("DEDUP_TTL_MINUTES", "10")));
        Duration window = Duration.ofSeconds(Long.parseLong(env("WINDOW_SECONDS", "60")));
        Duration allowedLateness = Duration.ofSeconds(Long.parseLong(env("ALLOWED_LATENESS_SECONDS", "120")));
        Duration maxOutOfOrder = Duration.ofMillis(Long.parseLong(env("MAX_OUT_OF_ORDER_MILLIS", "5000")));
        Duration idleness = Duration.ofSeconds(Long.parseLong(env("IDLE_PARTITION_SECONDS", "30")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Long.parseLong(env("CHECKPOINT_INTERVAL_MILLIS", "30000")));
        // Safe here: no operator mutates or holds on to its input records.
        env.getConfig().enableObjectReuse();

        KafkaSource<AdEvent> source = KafkaSource.<AdEvent>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topics)
                .setGroupId(env("CONSUMER_GROUP", "ad-events-job"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new AdEventDeserializer())
                .build();

        // Event time with bounded out-of-orderness. A partition that delivers nothing for `idleness`
        // stops holding the watermark back. When all traffic stops, the newest window is emitted
        // once events arrive again.
        WatermarkStrategy<AdEvent> watermarks = WatermarkStrategy
                .<AdEvent>forBoundedOutOfOrderness(maxOutOfOrder)
                .withTimestampAssigner((event, recordTimestamp) -> event.timestamp)
                .withIdleness(idleness);

        DataStream<AdEvent> events = env.fromSource(source, watermarks, "kafka-ad-events").uid("kafka-source");

        // 1. Raw archive, before deduplication: the archive keeps exactly what was received.
        events.sinkTo(new S3ArchiveSink(
                        env("S3_ENDPOINT", "http://localhost:4566"),
                        env("AWS_REGION", "us-east-1"),
                        env("S3_BUCKET", "ad-events-archive"),
                        Integer.parseInt(env("ARCHIVE_MAX_EVENTS", "20000")),
                        Long.parseLong(env("ARCHIVE_MAX_AGE_MILLIS", "60000"))))
                .name("s3-raw-archive").uid("s3-raw-archive");

        // 2. Deduplicate by event id.
        DataStream<AdEvent> unique = events
                .map(AdEvent::withoutRaw).name("drop-raw").uid("drop-raw")
                .keyBy(e -> e.eventId)
                .process(new DeduplicateById(dedupTtl)).name("dedup-by-event-id").uid("dedup-by-event-id");

        // 3. 1-minute tumbling windows per campaign/variant and per experiment/variant.
        DataStream<WindowAggregate> byCampaign = unique
                .keyBy(e -> WindowAggregate.key(e.campaignId, e.variant))
                .window(TumblingEventTimeWindows.of(window))
                .allowedLateness(allowedLateness)
                .aggregate(new WindowAggregate.Counts(), new WindowAggregate.Emit(WindowAggregate.CAMPAIGN))
                .name("campaign-variant-1m").uid("campaign-variant-1m");

        DataStream<WindowAggregate> byExperiment = unique
                .keyBy(e -> WindowAggregate.key(e.experimentId, e.variant))
                .window(TumblingEventTimeWindows.of(window))
                .allowedLateness(allowedLateness)
                .aggregate(new WindowAggregate.Counts(), new WindowAggregate.Emit(WindowAggregate.EXPERIMENT))
                .name("experiment-variant-1m").uid("experiment-variant-1m");

        // 4. Aggregates to Redis.
        byCampaign.union(byExperiment)
                .sinkTo(new RedisAggregateSink(
                        env("REDIS_HOST", "localhost"),
                        Integer.parseInt(env("REDIS_PORT", "6379")),
                        Duration.ofHours(Long.parseLong(env("REDIS_TTL_HOURS", "24"))).toSeconds()))
                .name("redis-aggregates").uid("redis-aggregates");

        env.execute("ad-events: dedup, 1m aggregates, raw archive");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
