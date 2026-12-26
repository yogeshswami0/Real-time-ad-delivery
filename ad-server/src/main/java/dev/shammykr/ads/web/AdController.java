package dev.shammykr.ads.web;

import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import dev.shammykr.ads.catalog.CampaignCatalog.Ad;
import dev.shammykr.ads.events.AdEvent;
import dev.shammykr.ads.events.EventPublisher;
import dev.shammykr.ads.experiment.ExperimentAssigner;
import dev.shammykr.ads.experiment.ExperimentAssigner.Variant;
import dev.shammykr.ads.serving.AdSelector;
import dev.shammykr.ads.serving.AdSelector.Selection;
import dev.shammykr.ads.serving.BudgetTracker;
import dev.shammykr.ads.serving.ImpressionStore;
import dev.shammykr.ads.serving.ImpressionStore.ServedImpression;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@RestController
public class AdController {

    /** Request context for one ad slot. */
    public record AdRequest(
            @NotBlank @Size(max = 128) String userId,
            @NotBlank @Size(max = 32) String deviceType,
            @NotBlank @Size(max = 8) String country,
            @NotBlank @Size(max = 16) String ageBucket,
            @NotBlank @Size(max = 32) String placement) {
    }

    public record AdResponse(String impressionId, String adId, String campaignId, String title, double bidCpc,
                             double predictedCtr, double rankScore, String experimentId, String variant,
                             int eligibleAds) {
    }

    public record ClickRequest(@NotBlank @Size(max = 64) String impressionId) {
    }

    public record ClickResponse(String eventId, String impressionId, String adId, String campaignId,
                                String variant, double cost) {
    }

    private final AdSelector selector;
    private final ExperimentAssigner experiments;
    private final ImpressionStore impressions;
    private final BudgetTracker budgets;
    private final EventPublisher events;

    public AdController(AdSelector selector, ExperimentAssigner experiments, ImpressionStore impressions,
                        BudgetTracker budgets, EventPublisher events) {
        this.selector = selector;
        this.experiments = experiments;
        this.impressions = impressions;
        this.budgets = budgets;
        this.events = events;
    }

    /** Returns the winning ad (200), or 204 when no ad targets this context or every match is out of budget. */
    @PostMapping("/ad")
    public ResponseEntity<AdResponse> serveAd(@Valid @RequestBody AdRequest req) {
        Variant variant = experiments.assign(req.userId());
        Selection selection = selector
                .select(req.deviceType(), req.country(), req.ageBucket(), req.placement(), variant)
                .orElse(null);
        if (selection == null) {
            return ResponseEntity.noContent().build();
        }
        Ad ad = selection.ad();
        String impressionId = UUID.randomUUID().toString();
        String experimentId = experiments.experimentId();
        impressions.put(new ServedImpression(impressionId, ad.id(), ad.campaignId(), experimentId, variant,
                ad.bidMicros()));
        events.publish(new AdEvent(UUID.randomUUID().toString(), AdEvent.IMPRESSION, impressionId, ad.id(),
                ad.campaignId(), experimentId, variant.name(), System.currentTimeMillis(), 0));
        return ResponseEntity.ok(new AdResponse(impressionId, ad.id(), ad.campaignId(), ad.title(),
                ad.bidMicros() / 1_000_000.0, selection.predictedCtr(), selection.score(), experimentId,
                variant.name(), selection.eligibleAds()));
    }

    /**
     * Records a click on a served impression and charges the campaign its bid. Unknown, expired and
     * already-clicked impressions get 404, so an impression is never charged twice.
     */
    @PostMapping("/click")
    public ResponseEntity<ClickResponse> click(@Valid @RequestBody ClickRequest req) {
        ServedImpression imp = impressions.consume(req.impressionId());
        if (imp == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND,
                    "unknown, expired or already clicked impression " + req.impressionId());
        }
        budgets.charge(imp.campaignId(), imp.bidMicros());
        String eventId = UUID.randomUUID().toString();
        events.publish(new AdEvent(eventId, AdEvent.CLICK, imp.impressionId(), imp.adId(), imp.campaignId(),
                imp.experimentId(), imp.variant().name(), System.currentTimeMillis(), imp.bidMicros()));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new ClickResponse(eventId, imp.impressionId(),
                imp.adId(), imp.campaignId(), imp.variant().name(), imp.bidMicros() / 1_000_000.0));
    }
}
