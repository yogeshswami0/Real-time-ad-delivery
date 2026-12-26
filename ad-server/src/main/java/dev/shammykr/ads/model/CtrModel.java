package dev.shammykr.ads.model;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.shammykr.ads.AdServerProperties;
import dev.shammykr.ads.catalog.CampaignCatalog.Ad;

/**
 * Logistic-regression CTR model trained offline by model-training/train_ctr_model.py.
 *
 * <p>The exported JSON holds one weight per one-hot feature, named {@code feature=value} for base
 * features and {@code a_x_b=valueA|valueB} for crosses. Predicted CTR is
 * {@code sigmoid(intercept + sum of the weights of the active features)}; features the model never
 * saw contribute 0.
 *
 * <p>To keep serving cheap, the logit is split into a per-request part (computed once per request),
 * a per-ad part (precomputed at startup) and the two request-by-ad crosses, which are looked up in
 * small per-ad maps without building strings on the hot path.
 */
@Component
public class CtrModel {

    private static final Logger log = LoggerFactory.getLogger(CtrModel.class);

    static final List<String> SUPPORTED_FEATURES = List.of("device", "country", "age", "placement", "category", "ad");
    static final List<List<String>> SUPPORTED_CROSSES = List.of(
            List.of("category", "age"), List.of("category", "device"), List.of("placement", "device"));

    record ModelFile(String modelType, String trainedAt, List<String> features, List<List<String>> crosses,
                     double intercept, Map<String, Double> weights, Map<String, Object> metrics) {
    }

    private final double intercept;
    private final Map<String, Double> weights;
    private final String trainedAt;
    private final Map<String, Object> metrics;
    private final List<String> features;
    private final List<List<String>> crosses;

    public CtrModel(AdServerProperties props, ObjectMapper mapper) throws IOException {
        ModelFile file;
        try (InputStream in = props.model().getInputStream()) {
            file = mapper.readValue(in, ModelFile.class);
        }
        if (!"logistic_regression".equals(file.modelType())
                || !SUPPORTED_FEATURES.equals(file.features())
                || !SUPPORTED_CROSSES.equals(file.crosses())) {
            throw new IllegalStateException("CTR model " + props.model() + " uses features " + file.features()
                    + " and crosses " + file.crosses() + "; this server supports " + SUPPORTED_FEATURES
                    + " and " + SUPPORTED_CROSSES);
        }
        this.intercept = file.intercept();
        this.weights = Map.copyOf(file.weights());
        this.trainedAt = file.trainedAt();
        this.metrics = file.metrics() == null ? Map.of() : Map.copyOf(file.metrics());
        this.features = List.copyOf(file.features());
        this.crosses = List.copyOf(file.crosses());
        log.info("Loaded CTR model trained at {} with {} weights, holdout metrics {}",
                trainedAt, weights.size(), file.metrics());
    }

    /** The part of the logit that depends only on the request. */
    public RequestTerms requestTerms(String deviceType, String country, String ageBucket, String placement) {
        double z = intercept
                + w("device=" + deviceType)
                + w("country=" + country)
                + w("age=" + ageBucket)
                + w("placement=" + placement)
                + w("placement_x_device=" + placement + "|" + deviceType);
        return new RequestTerms(z, deviceType, ageBucket);
    }

    /** The part of the logit that depends only on the ad, plus its cross weights keyed by request value. */
    public AdTerms adTerms(Ad ad) {
        double z = w("category=" + ad.category()) + w("ad=" + ad.id());
        return new AdTerms(z,
                crossWeights("category_x_age=" + ad.category() + "|"),
                crossWeights("category_x_device=" + ad.category() + "|"));
    }

    public double predict(RequestTerms request, AdTerms ad) {
        double z = request.logit() + ad.logit()
                + ad.byAgeBucket().getOrDefault(request.ageBucket(), 0.0)
                + ad.byDeviceType().getOrDefault(request.deviceType(), 0.0);
        return 1.0 / (1.0 + Math.exp(-z));
    }

    public String trainedAt() {
        return trainedAt;
    }

    public double intercept() {
        return intercept;
    }

    public Map<String, Double> weights() {
        return weights;
    }

    public Map<String, Object> metrics() {
        return metrics;
    }

    public List<String> features() {
        return features;
    }

    public List<List<String>> crosses() {
        return crosses;
    }

    public record FeatureTerm(String feature, String value, double weight) {
    }

    public List<FeatureTerm> explainTerms(String deviceType, String country, String ageBucket, String placement, Ad ad) {
        return List.of(
                new FeatureTerm("intercept", "baseline", intercept),
                new FeatureTerm("device", deviceType, w("device=" + deviceType)),
                new FeatureTerm("country", country, w("country=" + country)),
                new FeatureTerm("age", ageBucket, w("age=" + ageBucket)),
                new FeatureTerm("placement", placement, w("placement=" + placement)),
                new FeatureTerm("placement_x_device", placement + "|" + deviceType,
                        w("placement_x_device=" + placement + "|" + deviceType)),
                new FeatureTerm("category", ad.category(), w("category=" + ad.category())),
                new FeatureTerm("ad", ad.id(), w("ad=" + ad.id())),
                new FeatureTerm("category_x_age", ad.category() + "|" + ageBucket,
                        w("category_x_age=" + ad.category() + "|" + ageBucket)),
                new FeatureTerm("category_x_device", ad.category() + "|" + deviceType,
                        w("category_x_device=" + ad.category() + "|" + deviceType)));
    }

    private double w(String feature) {
        return weights.getOrDefault(feature, 0.0);
    }

    private Map<String, Double> crossWeights(String prefix) {
        Map<String, Double> byValue = new HashMap<>();
        weights.forEach((name, weight) -> {
            if (name.startsWith(prefix)) {
                byValue.put(name.substring(prefix.length()), weight);
            }
        });
        return Map.copyOf(byValue);
    }

    public record RequestTerms(double logit, String deviceType, String ageBucket) {
    }

    public record AdTerms(double logit, Map<String, Double> byAgeBucket, Map<String, Double> byDeviceType) {
    }
}
