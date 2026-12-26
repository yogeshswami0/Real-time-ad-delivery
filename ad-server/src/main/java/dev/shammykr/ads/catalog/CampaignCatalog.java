package dev.shammykr.ads.catalog;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.shammykr.ads.AdServerProperties;

/**
 * The in-memory catalog of campaigns and their ads, loaded once from the seed JSON at startup.
 */
@Component
public class CampaignCatalog {

    private static final Logger log = LoggerFactory.getLogger(CampaignCatalog.class);

    /** Shape of campaigns.json. Empty targeting lists mean "any value". */
    record CampaignFile(List<CampaignSpec> campaigns) {
    }

    record CampaignSpec(String id, String advertiser, String name, String category, double dailyBudget,
                        TargetingSpec targeting, List<AdSpec> ads) {
    }

    record TargetingSpec(List<String> deviceTypes, List<String> countries, List<String> ageBuckets) {
    }

    record AdSpec(String id, String title, double bidCpc) {
    }

    private final List<Ad> ads;
    private final List<CampaignSummary> campaigns;
    private final int campaignCount;

    public record CampaignSummary(String id, String advertiser, String name, String category,
                                  double dailyBudget, TargetingSpec targeting, List<AdSpec> ads) {
    }

    public CampaignCatalog(AdServerProperties props, ObjectMapper mapper) throws IOException {
        CampaignFile file;
        try (InputStream in = props.campaigns().getInputStream()) {
            file = mapper.readValue(in, CampaignFile.class);
        }
        List<Ad> loaded = new ArrayList<>();
        List<CampaignSummary> summaries = new ArrayList<>();
        for (CampaignSpec c : file.campaigns()) {
            Targeting targeting = new Targeting(
                    toSet(c.targeting().deviceTypes()),
                    toSet(c.targeting().countries()),
                    toSet(c.targeting().ageBuckets()));
            long budgetMicros = Math.round(c.dailyBudget() * 1_000_000);
            for (AdSpec a : c.ads()) {
                loaded.add(new Ad(a.id(), c.id(), c.category(), a.title(),
                        Math.round(a.bidCpc() * 1_000_000), budgetMicros, targeting));
            }
            summaries.add(new CampaignSummary(c.id(), c.advertiser(), c.name(), c.category(),
                    c.dailyBudget(), c.targeting(), c.ads()));
        }
        this.ads = List.copyOf(loaded);
        this.campaigns = List.copyOf(summaries);
        this.campaignCount = file.campaigns().size();
        log.info("Loaded {} campaigns with {} ads from {}", campaignCount, ads.size(), props.campaigns());
    }

    public List<Ad> ads() {
        return ads;
    }

    public List<CampaignSummary> campaigns() {
        return campaigns;
    }

    public int campaignCount() {
        return campaignCount;
    }

    private static Set<String> toSet(List<String> values) {
        return values == null || values.isEmpty() ? null : Set.copyOf(values);
    }

    /** A null set means the campaign does not restrict that dimension. */
    public record Targeting(Set<String> deviceTypes, Set<String> countries, Set<String> ageBuckets) {

        public boolean matches(String deviceType, String country, String ageBucket) {
            return (deviceTypes == null || deviceTypes.contains(deviceType))
                    && (countries == null || countries.contains(country))
                    && (ageBuckets == null || ageBuckets.contains(ageBucket));
        }
    }

    /** One servable ad. Money is held in micros (1 USD = 1,000,000) to avoid floating-point drift. */
    public record Ad(String id, String campaignId, String category, String title,
                     long bidMicros, long campaignDailyBudgetMicros, Targeting targeting) {
    }
}
