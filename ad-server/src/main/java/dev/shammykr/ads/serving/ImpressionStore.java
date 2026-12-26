package dev.shammykr.ads.serving;

import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import dev.shammykr.ads.AdServerProperties;
import dev.shammykr.ads.experiment.ExperimentAssigner.Variant;

/**
 * Remembers recently served impressions so {@code POST /click} can attribute a click to its ad,
 * campaign and experiment variant. Entries expire after {@code ads.impression-ttl}; a click removes
 * its impression, so each impression can be clicked (and charged) at most once.
 */
@Component
public class ImpressionStore {

    public record ServedImpression(String impressionId, String adId, String campaignId,
                                   String experimentId, Variant variant, long bidMicros) {
    }

    private final Cache<String, ServedImpression> cache;

    public ImpressionStore(AdServerProperties props) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(props.impressionTtl())
                .maximumSize(props.impressionCacheSize())
                .build();
    }

    public void put(ServedImpression impression) {
        cache.put(impression.impressionId(), impression);
    }

    /** Returns and forgets the impression, or null if it is unknown, expired or already clicked. */
    public ServedImpression consume(String impressionId) {
        return cache.asMap().remove(impressionId);
    }
}
