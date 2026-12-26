package dev.shammykr.ads.serving;

import java.util.List;
import java.util.Optional;

import org.springframework.stereotype.Component;

import dev.shammykr.ads.catalog.CampaignCatalog;
import dev.shammykr.ads.catalog.CampaignCatalog.Ad;
import dev.shammykr.ads.experiment.ExperimentAssigner.Variant;
import dev.shammykr.ads.model.CtrModel;
import dev.shammykr.ads.model.CtrModel.AdTerms;
import dev.shammykr.ads.model.CtrModel.RequestTerms;

/**
 * Picks the winning ad for a request: filter by targeting and remaining budget, then rank.
 *
 * <ul>
 *   <li>Variant A ranks by {@code bid x predicted CTR}, the expected revenue of one impression.</li>
 *   <li>Variant B ranks by {@code bid} alone.</li>
 * </ul>
 *
 * Predicted CTR is computed for the winner in both variants so it can be returned and logged.
 */
@Component
public class AdSelector {

    private final CtrModel model;
    private final BudgetTracker budgets;
    private final List<Candidate> candidates;

    public AdSelector(CampaignCatalog catalog, CtrModel model, BudgetTracker budgets) {
        this.model = model;
        this.budgets = budgets;
        this.candidates = catalog.ads().stream().map(ad -> new Candidate(ad, model.adTerms(ad))).toList();
    }

    public record Selection(Ad ad, double predictedCtr, double score, int eligibleAds) {
    }

    public Optional<Selection> select(String deviceType, String country, String ageBucket, String placement,
                                      Variant variant) {
        RequestTerms request = model.requestTerms(deviceType, country, ageBucket, placement);
        Candidate best = null;
        double bestScore = Double.NEGATIVE_INFINITY;
        double bestCtr = 0;
        int eligible = 0;
        for (Candidate c : candidates) {
            Ad ad = c.ad();
            if (!ad.targeting().matches(deviceType, country, ageBucket)
                    || !budgets.hasBudget(ad.campaignId(), ad.campaignDailyBudgetMicros())) {
                continue;
            }
            eligible++;
            double bid = ad.bidMicros() / 1_000_000.0;
            double ctr = variant == Variant.A ? model.predict(request, c.terms()) : Double.NaN;
            double score = variant == Variant.A ? bid * ctr : bid;
            if (score > bestScore) {
                best = c;
                bestScore = score;
                bestCtr = ctr;
            }
        }
        if (best == null) {
            return Optional.empty();
        }
        if (variant == Variant.B) {
            bestCtr = model.predict(request, best.terms());
        }
        return Optional.of(new Selection(best.ad(), bestCtr, bestScore, eligible));
    }

    private record Candidate(Ad ad, AdTerms terms) {
    }
}
