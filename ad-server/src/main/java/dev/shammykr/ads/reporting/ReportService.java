package dev.shammykr.ads.reporting;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

/**
 * Reads the 1-minute window aggregates that the Flink job writes to Redis and rolls them up.
 *
 * <p>Layout (written by stream-job RedisAggregateSink), for scope {@code campaign} or {@code experiment}:
 * <pre>
 * agg:{scope}:{id}:windows      ZSET of window start times (epoch ms)
 * agg:{scope}:{id}:{start}      HASH {variant}:impressions, {variant}:clicks, {variant}:spend_micros
 * </pre>
 * Totals are computed at read time from the windows, so a window rewritten by the job (late events,
 * restart) never double counts. One ZRANGEBYSCORE plus one pipelined round trip of HGETALLs.
 */
@Service
public class ReportService {

    static final Duration WINDOW = Duration.ofMinutes(1);
    private static final int RECENT_WINDOWS = 10;

    private final StringRedisTemplate redis;

    public ReportService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public record Metrics(long impressions, long clicks, double ctr, double spend) {

        static Metrics of(long impressions, long clicks, long spendMicros) {
            return new Metrics(impressions, clicks, impressions == 0 ? 0.0 : (double) clicks / impressions,
                    spendMicros / 1_000_000.0);
        }
    }

    public record WindowReport(Instant windowStart, Instant windowEnd, Map<String, Metrics> variants) {
    }

    public record Report(String scope, String id, long windowSeconds, int windows, Instant from, Instant to,
                         Metrics totals, Map<String, Metrics> variants, List<WindowReport> recentWindows) {
    }

    /**
     * @param minutes only include windows that started in the last {@code minutes} minutes, or all
     *                retained windows (24 hours by default) when null
     */
    public Optional<Report> report(String scope, String id, Integer minutes) {
        String prefix = "agg:" + scope + ":" + id + ":";
        double min = minutes == null ? Double.NEGATIVE_INFINITY
                : System.currentTimeMillis() - Duration.ofMinutes(minutes).toMillis();
        Set<String> starts = redis.opsForZSet().rangeByScore(prefix + "windows", min, Double.POSITIVE_INFINITY);
        if (starts == null || starts.isEmpty()) {
            return Optional.empty();
        }
        List<String> ordered = new ArrayList<>(starts);
        List<Object> hashes = redis.executePipelined((RedisCallback<Object>) conn -> {
            for (String start : ordered) {
                hGetAll(conn, prefix + start);
            }
            return null;
        });

        Map<String, long[]> totalsByVariant = new TreeMap<>();
        List<WindowReport> windows = new ArrayList<>();
        for (int i = 0; i < ordered.size(); i++) {
            @SuppressWarnings("unchecked")
            Map<String, String> hash = (Map<String, String>) hashes.get(i);
            if (hash == null || hash.isEmpty()) {
                continue; // expired between the ZRANGE and the HGETALL
            }
            Map<String, long[]> byVariant = parseWindow(hash);
            byVariant.forEach((variant, c) -> {
                long[] t = totalsByVariant.computeIfAbsent(variant, v -> new long[3]);
                t[0] += c[0];
                t[1] += c[1];
                t[2] += c[2];
            });
            Instant start = Instant.ofEpochMilli(Long.parseLong(ordered.get(i)));
            windows.add(new WindowReport(start, start.plus(WINDOW), toMetrics(byVariant)));
        }
        if (windows.isEmpty()) {
            return Optional.empty();
        }
        long[] all = new long[3];
        totalsByVariant.values().forEach(t -> {
            all[0] += t[0];
            all[1] += t[1];
            all[2] += t[2];
        });
        List<WindowReport> recent = windows.subList(Math.max(0, windows.size() - RECENT_WINDOWS), windows.size());
        return Optional.of(new Report(scope, id, WINDOW.toSeconds(), windows.size(),
                windows.getFirst().windowStart(), windows.getLast().windowEnd(),
                Metrics.of(all[0], all[1], all[2]), toMetrics(totalsByVariant), List.copyOf(recent.reversed())));
    }

    private static void hGetAll(RedisConnection conn, String key) {
        conn.hashCommands().hGetAll(key.getBytes(StandardCharsets.UTF_8));
    }

    /** {"A:impressions": "10", "A:clicks": "1", ...} to {A: [impressions, clicks, spendMicros]}. */
    private static Map<String, long[]> parseWindow(Map<String, String> hash) {
        Map<String, long[]> byVariant = new TreeMap<>();
        hash.forEach((field, value) -> {
            int sep = field.indexOf(':');
            if (sep < 0) {
                return;
            }
            long[] c = byVariant.computeIfAbsent(field.substring(0, sep), v -> new long[3]);
            long n = Long.parseLong(value);
            switch (field.substring(sep + 1)) {
                case "impressions" -> c[0] = n;
                case "clicks" -> c[1] = n;
                case "spend_micros" -> c[2] = n;
                default -> {
                }
            }
        });
        return byVariant;
    }

    private static Map<String, Metrics> toMetrics(Map<String, long[]> byVariant) {
        Map<String, Metrics> out = new TreeMap<>();
        byVariant.forEach((variant, c) -> out.put(variant, Metrics.of(c[0], c[1], c[2])));
        return out;
    }
}
