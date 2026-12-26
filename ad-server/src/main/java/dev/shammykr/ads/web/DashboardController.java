package dev.shammykr.ads.web;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.xml.parsers.DocumentBuilderFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.shammykr.ads.catalog.CampaignCatalog;
import dev.shammykr.ads.catalog.CampaignCatalog.Ad;
import dev.shammykr.ads.catalog.CampaignCatalog.CampaignSummary;
import dev.shammykr.ads.experiment.ExperimentAssigner;
import dev.shammykr.ads.experiment.ExperimentAssigner.Variant;
import dev.shammykr.ads.model.CtrModel;
import dev.shammykr.ads.model.CtrModel.AdTerms;
import dev.shammykr.ads.model.CtrModel.FeatureTerm;
import dev.shammykr.ads.model.CtrModel.RequestTerms;
import dev.shammykr.ads.serving.BudgetTracker;
import dev.shammykr.ads.web.AdController.AdRequest;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.validation.Valid;

/**
 * Read-only backend endpoints powering the built-in executive dashboard at {@code /}.
 * None of these endpoints mutate budgets, impressions, Kafka topics, or Redis state.
 */
@RestController
@RequestMapping("/api/dashboard")
public class DashboardController {

    private final CampaignCatalog catalog;
    private final CtrModel model;
    private final ExperimentAssigner experiments;
    private final BudgetTracker budgets;
    private final MeterRegistry meters;
    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final String flinkUrl;
    private final String s3Endpoint;
    private final String s3Bucket;
    private final HttpClient http;

    public DashboardController(
            CampaignCatalog catalog,
            CtrModel model,
            ExperimentAssigner experiments,
            BudgetTracker budgets,
            MeterRegistry meters,
            StringRedisTemplate redis,
            ObjectMapper mapper,
            @Value("${FLINK_URL:http://localhost:8081}") String flinkUrl,
            @Value("${S3_ENDPOINT:http://localhost:4566}") String s3Endpoint,
            @Value("${S3_BUCKET:ad-events-archive}") String s3Bucket) {
        this.catalog = catalog;
        this.model = model;
        this.experiments = experiments;
        this.budgets = budgets;
        this.meters = meters;
        this.redis = redis;
        this.mapper = mapper;
        this.flinkUrl = flinkUrl.endsWith("/") ? flinkUrl.substring(0, flinkUrl.length() - 1) : flinkUrl;
        this.s3Endpoint = s3Endpoint.endsWith("/") ? s3Endpoint.substring(0, s3Endpoint.length() - 1) : s3Endpoint;
        this.s3Bucket = s3Bucket;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    @GetMapping("/overview")
    public Map<String, Object> overview() {
        Counter published = meters.find("ads.events.published").counter();
        Counter failed = meters.find("ads.events.failed").counter();

        boolean redisUp = checkRedis();
        List<Map<String, Object>> campaigns = new ArrayList<>(catalog.campaigns().size());
        Map<String, Integer> categoryCounts = new LinkedHashMap<>();
        double totalBudget = 0;
        double totalSpent = 0;
        int exhausted = 0;
        for (CampaignSummary c : catalog.campaigns()) {
            double spent = budgets.spentTodayMicros(c.id()) / 1_000_000.0;
            totalBudget += c.dailyBudget();
            totalSpent += spent;
            if (spent >= c.dailyBudget()) {
                exhausted++;
            }
            categoryCounts.merge(c.category(), 1, Integer::sum);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", c.id());
            row.put("advertiser", c.advertiser());
            row.put("name", c.name());
            row.put("category", c.category());
            row.put("dailyBudget", c.dailyBudget());
            row.put("spentToday", round(spent, 2));
            row.put("exhausted", spent >= c.dailyBudget());
            row.put("targeting", c.targeting());
            row.put("ads", c.ads());
            campaigns.add(row);
        }

        List<Map.Entry<String, Double>> sortedWeights = model.weights().entrySet().stream()
                .sorted(Map.Entry.comparingByValue())
                .toList();
        List<Map<String, Object>> topNegative = sortedWeights.stream()
                .limit(12)
                .map(e -> Map.<String, Object>of("name", e.getKey(), "weight", e.getValue()))
                .toList();
        List<Map<String, Object>> topPositive = sortedWeights.stream()
                .sorted(Map.Entry.<String, Double>comparingByValue(Comparator.reverseOrder()))
                .limit(12)
                .map(e -> Map.<String, Object>of("name", e.getKey(), "weight", e.getValue()))
                .toList();

        Map<String, Object> modelInfo = new LinkedHashMap<>();
        modelInfo.put("modelType", "logistic_regression");
        modelInfo.put("trainedAt", model.trainedAt());
        modelInfo.put("intercept", model.intercept());
        modelInfo.put("weightCount", model.weights().size());
        modelInfo.put("features", model.features());
        modelInfo.put("crosses", model.crosses());
        modelInfo.put("metrics", model.metrics());
        modelInfo.put("topPositive", topPositive);
        modelInfo.put("topNegative", topNegative);

        Map<String, Object> exp = Map.of(
                "id", experiments.experimentId(),
                "variantBPercent", experiments.variantBPercent(),
                "variantBBuckets", experiments.variantBBuckets(),
                "variantAPercent", 100 - experiments.variantBPercent());

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", "UP");
        out.put("redisUp", redisUp);
        out.put("campaignCount", catalog.campaignCount());
        out.put("adCount", catalog.ads().size());
        out.put("exhaustedCampaigns", exhausted);
        out.put("totalDailyBudget", round(totalBudget, 2));
        out.put("totalSpentToday", round(totalSpent, 2));
        out.put("eventsPublished", published == null ? 0L : (long) published.count());
        out.put("eventsFailed", failed == null ? 0L : (long) failed.count());
        out.put("categories", categoryCounts);
        out.put("experiment", exp);
        out.put("model", modelInfo);
        out.put("campaigns", campaigns);
        return out;
    }

    /**
     * Dry-run auction explainer: shows A/B hash bucket, targeting & budget funnel, per-feature ML
     * logit math, and side-by-side winner comparison for Variant A vs Variant B.
     */
    @PostMapping("/explain")
    public Map<String, Object> explain(@Valid @RequestBody AdRequest req) {
        int bucket = experiments.bucketFor(req.userId());
        Variant assigned = experiments.assign(req.userId());
        RequestTerms rt = model.requestTerms(req.deviceType(), req.country(), req.ageBucket(), req.placement());

        int totalAds = catalog.ads().size();
        int targetingMatched = 0;
        int outOfBudget = 0;
        List<ScoredCandidate> eligible = new ArrayList<>();

        for (Ad ad : catalog.ads()) {
            if (!ad.targeting().matches(req.deviceType(), req.country(), req.ageBucket())) {
                continue;
            }
            targetingMatched++;
            long spentMicros = budgets.spentTodayMicros(ad.campaignId());
            if (spentMicros >= ad.campaignDailyBudgetMicros()) {
                outOfBudget++;
                continue;
            }
            AdTerms at = model.adTerms(ad);
            double bid = ad.bidMicros() / 1_000_000.0;
            double pCtr = model.predict(rt, at);
            double expectedValue = bid * pCtr;
            eligible.add(new ScoredCandidate(ad, bid, pCtr, expectedValue,
                    spentMicros / 1_000_000.0, ad.campaignDailyBudgetMicros() / 1_000_000.0));
        }

        List<ScoredCandidate> rankedByA = eligible.stream()
                .sorted(Comparator.comparingDouble(ScoredCandidate::expectedValue).reversed())
                .toList();
        List<ScoredCandidate> rankedByB = eligible.stream()
                .sorted(Comparator.comparingDouble(ScoredCandidate::bid).reversed())
                .toList();

        ScoredCandidate winnerA = rankedByA.isEmpty() ? null : rankedByA.getFirst();
        ScoredCandidate winnerB = rankedByB.isEmpty() ? null : rankedByB.getFirst();
        ScoredCandidate actualWinner = assigned == Variant.A ? winnerA : winnerB;

        List<FeatureTerm> terms = actualWinner == null ? List.of()
                : model.explainTerms(req.deviceType(), req.country(), req.ageBucket(), req.placement(), actualWinner.ad());
        double logitSum = terms.stream().mapToDouble(FeatureTerm::weight).sum();

        List<Map<String, Object>> topCandidates = rankedByA.stream().limit(10).map(sc -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("adId", sc.ad().id());
            m.put("campaignId", sc.ad().campaignId());
            m.put("category", sc.ad().category());
            m.put("title", sc.ad().title());
            m.put("bidCpc", round(sc.bid(), 2));
            m.put("predictedCtr", sc.predictedCtr());
            m.put("expectedValue", sc.expectedValue());
            m.put("spentToday", round(sc.spentToday(), 2));
            m.put("dailyBudget", round(sc.dailyBudget(), 2));
            m.put("isWinnerA", winnerA != null && sc.ad().id().equals(winnerA.ad().id()));
            m.put("isWinnerB", winnerB != null && sc.ad().id().equals(winnerB.ad().id()));
            return m;
        }).toList();

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("request", req);
        out.put("experimentId", experiments.experimentId());
        out.put("hashBucket", bucket);
        out.put("variantBBuckets", experiments.variantBBuckets());
        out.put("assignedVariant", assigned.name());
        out.put("funnel", Map.of(
                "totalAds", totalAds,
                "targetingMatched", targetingMatched,
                "filteredOutByTargeting", totalAds - targetingMatched,
                "filteredOutByBudget", outOfBudget,
                "eligibleAds", eligible.size()));
        out.put("winnerA", winnerA == null ? null : toWinnerMap(winnerA));
        out.put("winnerB", winnerB == null ? null : toWinnerMap(winnerB));
        out.put("actualWinner", actualWinner == null ? null : toWinnerMap(actualWinner));
        out.put("logitBreakdown", terms);
        out.put("logitSum", logitSum);
        out.put("topCandidates", topCandidates);
        return out;
    }

    @GetMapping("/flink")
    public Map<String, Object> flink() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("uiUrl", "http://localhost:8081");
        try {
            JsonNode overview = getJson(flinkUrl + "/jobs/overview");
            JsonNode jobs = overview.path("jobs");
            if (!jobs.isArray() || jobs.isEmpty()) {
                out.put("reachable", true);
                out.put("jobFound", false);
                return out;
            }
            JsonNode chosen = jobs.get(0);
            for (JsonNode j : jobs) {
                if ("RUNNING".equals(j.path("state").asText())) {
                    chosen = j;
                    break;
                }
            }
            String jid = chosen.path("jid").asText();
            JsonNode plan = getJson(flinkUrl + "/jobs/" + jid);
            JsonNode checkpoints = getJson(flinkUrl + "/jobs/" + jid + "/checkpoints");

            long totalDuplicates = 0;
            long totalMalformed = 0;
            long sourceRecordsOut = 0;
            long dedupRecordsIn = 0;
            long dedupRecordsOut = 0;
            List<Map<String, Object>> vertices = new ArrayList<>();

            for (JsonNode v : plan.path("vertices")) {
                String vid = v.path("id").asText();
                String vname = v.path("name").asText();
                int parallelism = v.path("parallelism").asInt();
                String status = v.path("status").asText();
                long rIn = v.path("metrics").path("read-records").asLong();
                long rOut = v.path("metrics").path("write-records").asLong();

                Map<String, Object> vm = new LinkedHashMap<>();
                vm.put("id", vid);
                vm.put("name", vname);
                vm.put("parallelism", parallelism);
                vm.put("status", status);
                vm.put("recordsIn", rIn);
                vm.put("recordsOut", rOut);

                if (vname.contains("dedup-by-event-id")) {
                    dedupRecordsIn = rIn;
                    dedupRecordsOut = rOut;
                    totalDuplicates = Math.round(sumCustomMetric(jid, vid, "duplicateEvents"));
                    vm.put("duplicateEvents", totalDuplicates);
                }
                if (vname.contains("kafka-ad-events")) {
                    sourceRecordsOut = rOut;
                    totalMalformed = Math.round(sumCustomMetric(jid, vid, "malformedEvents"));
                    vm.put("malformedEvents", totalMalformed);
                }
                vertices.add(vm);
            }

            JsonNode cpCounts = checkpoints.path("counts");
            out.put("reachable", true);
            out.put("jobFound", true);
            out.put("jobId", jid);
            out.put("name", chosen.path("name").asText());
            out.put("state", chosen.path("state").asText());
            out.put("durationMs", chosen.path("duration").asLong());
            out.put("tasks", mapper.convertValue(chosen.path("tasks"), Map.class));
            out.put("checkpointsCompleted", cpCounts.path("completed").asLong());
            out.put("checkpointsFailed", cpCounts.path("failed").asLong());
            out.put("sourceRecordsOut", sourceRecordsOut);
            out.put("dedupRecordsIn", dedupRecordsIn);
            out.put("dedupRecordsOut", dedupRecordsOut);
            out.put("duplicateEvents", totalDuplicates);
            out.put("malformedEvents", totalMalformed);
            out.put("vertices", vertices);
            return out;
        } catch (Exception e) {
            out.put("reachable", false);
            out.put("error", e.getMessage());
            return out;
        }
    }

    @GetMapping("/archive")
    public Map<String, Object> archive() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("bucket", s3Bucket);
        out.put("endpoint", s3Endpoint);
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(s3Endpoint + "/" + s3Bucket + "?list-type=2"))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 404) {
                out.put("reachable", true);
                out.put("bucketExists", false);
                out.put("objectCount", 0);
                out.put("objects", List.of());
                return out;
            }
            if (resp.statusCode() >= 400) {
                out.put("reachable", false);
                out.put("error", "S3 returned HTTP " + resp.statusCode());
                return out;
            }

            DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
            dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            Document doc = dbf.newDocumentBuilder()
                    .parse(new ByteArrayInputStream(resp.body().getBytes(StandardCharsets.UTF_8)));
            NodeList contents = doc.getElementsByTagName("Contents");
            List<Map<String, Object>> objects = new ArrayList<>();
            long totalBytes = 0;
            for (int i = 0; i < contents.getLength(); i++) {
                Element el = (Element) contents.item(i);
                String key = textOf(el, "Key");
                long size = Long.parseLong(textOf(el, "Size"));
                String lastMod = textOf(el, "LastModified");
                totalBytes += size;
                objects.add(Map.of("key", key, "sizeBytes", size, "lastModified", lastMod));
            }
            objects.sort(Comparator.comparing((Map<String, Object> m) -> m.get("lastModified").toString()).reversed());
            out.put("reachable", true);
            out.put("bucketExists", true);
            out.put("objectCount", objects.size());
            out.put("totalBytes", totalBytes);
            out.put("objects", objects.stream().limit(20).toList());
            return out;
        } catch (Exception e) {
            out.put("reachable", false);
            out.put("error", e.getMessage());
            return out;
        }
    }

    private double sumCustomMetric(String jid, String vid, String metricSuffix) {
        try {
            String base = flinkUrl + "/jobs/" + jid + "/vertices/" + vid + "/subtasks/metrics";
            JsonNode list = getJson(base);
            List<String> matched = new ArrayList<>();
            for (JsonNode n : list) {
                String id = n.path("id").asText();
                if (id.endsWith("." + metricSuffix) || id.equals(metricSuffix)) {
                    matched.add(id);
                }
            }
            if (matched.isEmpty()) {
                return 0;
            }
            String joined = java.net.URLEncoder.encode(String.join(",", matched), StandardCharsets.UTF_8);
            JsonNode vals = getJson(base + "?get=" + joined + "&agg=sum");
            double sum = 0;
            for (JsonNode v : vals) {
                sum += v.path("sum").asDouble(v.path("value").asDouble(0));
            }
            return sum;
        } catch (Exception e) {
            return 0;
        }
    }

    private JsonNode getJson(String url) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(2))
                .GET()
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("HTTP " + resp.statusCode() + " from " + url);
        }
        return mapper.readTree(resp.body());
    }

    private boolean checkRedis() {
        try (var conn = redis.getConnectionFactory().getConnection()) {
            String pong = conn.ping();
            return "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            return false;
        }
    }

    private static String textOf(Element parent, String tag) {
        NodeList nl = parent.getElementsByTagName(tag);
        return nl.getLength() == 0 ? "" : nl.item(0).getTextContent();
    }

    private static Map<String, Object> toWinnerMap(ScoredCandidate sc) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("adId", sc.ad().id());
        m.put("campaignId", sc.ad().campaignId());
        m.put("category", sc.ad().category());
        m.put("title", sc.ad().title());
        m.put("bidCpc", round(sc.bid(), 2));
        m.put("predictedCtr", sc.predictedCtr());
        m.put("expectedValue", sc.expectedValue());
        return m;
    }

    private static double round(double v, int places) {
        double scale = Math.pow(10, places);
        return Math.round(v * scale) / scale;
    }

    private record ScoredCandidate(Ad ad, double bid, double predictedCtr, double expectedValue,
                                   double spentToday, double dailyBudget) {
    }
}
