package dev.shammykr.ads.stream;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * An impression or click event as published by the ad server (a Flink POJO: public fields and a
 * no-arg constructor).
 *
 * <p>{@code topic} and {@code raw} are filled in by the Kafka deserializer for the S3 archive, which
 * stores events exactly as received. {@link #withoutRaw()} drops the raw text before the stream is
 * shuffled for deduplication, so it is not serialised over the network.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class AdEvent {

    public static final String IMPRESSION = "impression";
    public static final String CLICK = "click";

    public String eventId;
    public String eventType;
    public String impressionId;
    public String adId;
    public String campaignId;
    public String experimentId;
    public String variant;
    /** Event time, epoch milliseconds. */
    public long timestamp;
    public long costMicros;

    @JsonIgnore
    public String topic;
    @JsonIgnore
    public String raw;

    public AdEvent() {
    }

    public boolean isValid() {
        return notBlank(eventId) && (IMPRESSION.equals(eventType) || CLICK.equals(eventType))
                && notBlank(campaignId) && notBlank(experimentId) && notBlank(variant)
                && timestamp > 0 && costMicros >= 0;
    }

    public AdEvent withoutRaw() {
        AdEvent e = new AdEvent();
        e.eventId = eventId;
        e.eventType = eventType;
        e.impressionId = impressionId;
        e.adId = adId;
        e.campaignId = campaignId;
        e.experimentId = experimentId;
        e.variant = variant;
        e.timestamp = timestamp;
        e.costMicros = costMicros;
        return e;
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }

    @Override
    public String toString() {
        return eventType + "{" + eventId + ", campaign=" + campaignId + ", variant=" + variant + ", ts=" + timestamp + "}";
    }
}
