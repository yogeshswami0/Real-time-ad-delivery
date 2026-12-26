package dev.shammykr.ads.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.shammykr.ads.AdServerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Publishes impression and click events to Kafka without blocking the request on the broker's ack.
 * Events are keyed by impression id, so an impression and its click land on the same partition.
 */
@Component
public class EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final AdServerProperties.Topics topics;
    private final Counter published;
    private final Counter failed;

    public EventPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, AdServerProperties props,
                          MeterRegistry meters) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topics = props.topics();
        this.published = meters.counter("ads.events.published");
        this.failed = meters.counter("ads.events.failed");
    }

    public void publish(AdEvent event) {
        String topic = AdEvent.CLICK.equals(event.eventType()) ? topics.clicks() : topics.impressions();
        String json;
        try {
            json = mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialise " + event, e);
        }
        try {
            kafka.send(topic, event.impressionId(), json).whenComplete((result, error) -> {
                if (error == null) {
                    published.increment();
                } else {
                    onFailure(event, error);
                }
            });
        } catch (RuntimeException e) {
            // send() throws if the producer cannot get metadata within max.block.ms.
            onFailure(event, e);
        }
    }

    private void onFailure(AdEvent event, Throwable error) {
        failed.increment();
        log.warn("Failed to publish {} event {}: {}", event.eventType(), event.eventId(), error.toString());
    }
}
