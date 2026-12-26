package dev.shammykr.ads;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.io.Resource;

@ConfigurationProperties("ads")
public record AdServerProperties(
        Resource campaigns,
        Resource model,
        Duration impressionTtl,
        long impressionCacheSize,
        Topics topics,
        Experiment experiment) {

    public record Topics(String impressions, String clicks) {
    }

    public record Experiment(String id, int variantBPercent) {
    }
}
