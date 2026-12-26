package dev.shammykr.ads.stream;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Parses Kafka records into {@link AdEvent}s. Malformed or incomplete records are counted in the
 * {@code malformedEvents} metric and skipped rather than failing the job.
 */
public class AdEventDeserializer implements KafkaRecordDeserializationSchema<AdEvent> {

    private static final Logger log = LoggerFactory.getLogger(AdEventDeserializer.class);

    private transient ObjectMapper mapper;
    private transient Counter malformed;

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, false);
        malformed = context.getMetricGroup().counter("malformedEvents");
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<AdEvent> out) throws IOException {
        byte[] value = record.value();
        if (value == null) {
            malformed.inc();
            return;
        }
        AdEvent event;
        try {
            event = mapper.readValue(value, AdEvent.class);
        } catch (IOException e) {
            onMalformed(record, e.getMessage());
            return;
        }
        if (!event.isValid()) {
            onMalformed(record, "missing or invalid fields");
            return;
        }
        event.topic = record.topic();
        event.raw = new String(value, StandardCharsets.UTF_8);
        out.collect(event);
    }

    private void onMalformed(ConsumerRecord<byte[], byte[]> record, String reason) {
        malformed.inc();
        if (log.isDebugEnabled()) {
            log.debug("Skipping malformed record {}-{}@{}: {}", record.topic(), record.partition(), record.offset(), reason);
        }
    }

    @Override
    public TypeInformation<AdEvent> getProducedType() {
        return TypeInformation.of(AdEvent.class);
    }
}
