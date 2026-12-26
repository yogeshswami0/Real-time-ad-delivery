import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Open-loop load test for {@code POST /ad}: sends requests at a fixed rate regardless of how fast
 * responses come back, and measures each request's latency from the moment it was <em>scheduled</em>
 * to be sent. A slow response therefore also counts against the requests queued behind it (no
 * coordinated omission).
 *
 * <p>Optionally simulates users clicking: each served ad is clicked with probability equal to the
 * ad's predicted CTR, so the reporting API shows realistic CTRs per A/B variant.
 *
 * <pre>
 * java bench/AdLoadTest.java --rate 2000 --duration 60
 * </pre>
 *
 * Options: --url (http://localhost:8080) --rate (2000 req/s) --duration (60 s) --warmup (10 s)
 * --users (100000) --clicks (true) --seed (1).
 */
public class AdLoadTest {

    static final String[] DEVICES = {"phone", "tablet", "desktop"};
    static final String[] COUNTRIES = {"US", "CA", "GB", "DE", "FR", "JP", "IN", "BR", "AU", "MX"};
    static final String[] AGES = {"18-24", "25-34", "35-44", "45-54", "55+"};
    static final String[] PLACEMENTS = {"feed", "search", "banner", "interstitial"};
    static final Pattern IMPRESSION_ID = Pattern.compile("\"impressionId\":\"([^\"]+)\"");
    static final Pattern PREDICTED_CTR = Pattern.compile("\"predictedCtr\":([0-9.Ee-]+)");

    public static void main(String[] args) throws Exception {
        String url = arg(args, "--url", "http://localhost:8080");
        int rate = Integer.parseInt(arg(args, "--rate", "2000"));
        int duration = Integer.parseInt(arg(args, "--duration", "60"));
        int warmup = Integer.parseInt(arg(args, "--warmup", "10"));
        int users = Integer.parseInt(arg(args, "--users", "100000"));
        boolean clicks = Boolean.parseBoolean(arg(args, "--clicks", "true"));
        long seed = Long.parseLong(arg(args, "--seed", "1"));

        ExecutorService pool = Executors.newFixedThreadPool(8);
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .executor(pool)
                .build();
        // Clicks use their own client so they never compete with ad requests for pooled connections.
        HttpClient clickClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        URI adUri = URI.create(url + "/ad");
        URI clickUri = URI.create(url + "/click");

        // Pre-build request bodies so the sender loop does no JSON work.
        Random rnd = new Random(seed);
        String[] bodies = new String[50_000];
        for (int i = 0; i < bodies.length; i++) {
            bodies[i] = String.format(
                    "{\"userId\":\"user-%d\",\"deviceType\":\"%s\",\"country\":\"%s\",\"ageBucket\":\"%s\",\"placement\":\"%s\"}",
                    rnd.nextInt(users), pick(rnd, DEVICES), pick(rnd, COUNTRIES), pick(rnd, AGES), pick(rnd, PLACEMENTS));
        }

        System.out.printf("Target %s at %d req/s: %ds warm-up, then %ds measured (clicks=%s)%n",
                adUri, rate, warmup, duration, clicks);
        run(client, clickClient, adUri, clickUri, bodies, rate, warmup, false, rnd);
        Result r = run(client, clickClient, adUri, clickUri, bodies, rate, duration, clicks, rnd);
        pool.shutdown();

        long[] lat = Arrays.copyOf(r.latencyNanos, r.completed);
        Arrays.sort(lat);
        System.out.println();
        System.out.printf("requests sent       %,d%n", r.sent);
        System.out.printf("ok (200 / 204)      %,d / %,d%n", r.ok.get(), r.noFill.get());
        System.out.printf("errors              %,d%n", r.errors.get());
        System.out.printf("clicks sent         %,d%n", r.clicks.get());
        System.out.printf("achieved rate       %,.0f req/s%n", r.completed / (r.elapsedNanos / 1e9));
        System.out.printf("latency p50         %.2f ms%n", pct(lat, 50));
        System.out.printf("latency p90         %.2f ms%n", pct(lat, 90));
        System.out.printf("latency p99         %.2f ms%n", pct(lat, 99));
        System.out.printf("latency p99.9       %.2f ms%n", pct(lat, 99.9));
        System.out.printf("latency max         %.2f ms%n", lat.length == 0 ? 0 : lat[lat.length - 1] / 1e6);
    }

    static final class Result {
        long[] latencyNanos;
        int sent;
        int completed;
        long elapsedNanos;
        final AtomicLong ok = new AtomicLong();
        final AtomicLong noFill = new AtomicLong();
        final AtomicLong errors = new AtomicLong();
        final AtomicLong clicks = new AtomicLong();
    }

    static Result run(HttpClient client, HttpClient clickClient, URI adUri, URI clickUri, String[] bodies, int rate, int seconds,
                      boolean clicks, Random rnd) throws InterruptedException {
        int total = rate * seconds;
        long intervalNanos = 1_000_000_000L / rate;
        Result r = new Result();
        r.latencyNanos = new long[total];
        AtomicLong completed = new AtomicLong();
        CountDownLatch done = new CountDownLatch(total);
        long start = System.nanoTime();
        for (int i = 0; i < total; i++) {
            long scheduled = start + i * intervalNanos;
            long wait;
            while ((wait = scheduled - System.nanoTime()) > 0) {
                LockSupport.parkNanos(wait);
            }
            HttpRequest req = HttpRequest.newBuilder(adUri)
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(bodies[i % bodies.length]))
                    .build();
            double clickRoll = rnd.nextDouble();
            client.sendAsync(req, HttpResponse.BodyHandlers.ofString()).whenComplete((resp, err) -> {
                long latency = System.nanoTime() - scheduled;
                if (err != null || (resp.statusCode() != 200 && resp.statusCode() != 204)) {
                    r.errors.incrementAndGet();
                } else {
                    r.latencyNanos[(int) completed.getAndIncrement()] = latency;
                    if (resp.statusCode() == 204) {
                        r.noFill.incrementAndGet();
                    } else {
                        r.ok.incrementAndGet();
                        if (clicks) {
                            maybeClick(clickClient, clickUri, resp.body(), clickRoll, r);
                        }
                    }
                }
                done.countDown();
            });
            r.sent++;
        }
        done.await(30, TimeUnit.SECONDS);
        r.elapsedNanos = System.nanoTime() - start;
        r.completed = (int) completed.get();
        return r;
    }

    /** Click with probability equal to the ad's predicted CTR (fire-and-forget, not timed). */
    static void maybeClick(HttpClient client, URI clickUri, String body, double roll, Result r) {
        Matcher ctr = PREDICTED_CTR.matcher(body);
        Matcher imp = IMPRESSION_ID.matcher(body);
        if (!ctr.find() || !imp.find() || roll >= Double.parseDouble(ctr.group(1))) {
            return;
        }
        HttpRequest click = HttpRequest.newBuilder(clickUri)
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"impressionId\":\"" + imp.group(1) + "\"}"))
                .build();
        r.clicks.incrementAndGet();
        client.sendAsync(click, HttpResponse.BodyHandlers.discarding());
    }

    static double pct(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int idx = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(idx, sorted.length - 1))] / 1e6;
    }

    static String pick(Random rnd, String[] values) {
        return values[rnd.nextInt(values.length)];
    }

    static String arg(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }
}
