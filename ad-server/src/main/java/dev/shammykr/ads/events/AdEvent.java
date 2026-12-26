package dev.shammykr.ads.events;

/**
 * The JSON event published to Kafka for every impression and click.
 *
 * <pre>
 * {"eventId":"...","eventType":"impression","impressionId":"...","adId":"ad-001-a","campaignId":"cmp-001",
 *  "experimentId":"exp-ranking-v1","variant":"A","timestamp":1767225600000,"costMicros":0}
 * </pre>
 *
 * @param timestamp  event time, epoch milliseconds (UTC)
 * @param costMicros what the advertiser is charged for this event: the bid for a click, 0 for an impression
 */
public record AdEvent(
        String eventId,
        String eventType,
        String impressionId,
        String adId,
        String campaignId,
        String experimentId,
        String variant,
        long timestamp,
        long costMicros) {

    public static final String IMPRESSION = "impression";
    public static final String CLICK = "click";
}
