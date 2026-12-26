import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Pushes synthetic impression and click events into Kafka as fast as possible, then measures how
 * many events per second the Flink job consumes, using Flink's REST API.
 *
 * <p>Events use the same JSON schema as the ad server, with campaign ids {@code bench-cmp-NNN} and a
 * per-run experiment id ({@code bench-<epoch seconds>}) so they don't mix with real traffic in
 * reports. A share of events is sent twice with the same event id to exercise deduplication.
 *
 * <p>Throughput is measured on the Flink {@code dedup-by-event-id} operator, which every event
 * passes through after the Kafka source: the {@code numRecordsIn} counter (summed over subtasks) is
 * sampled every second, and the sustained rate is the slope between 10% and 90% of the produced
 * events. Flink's own {@code numRecordsInPerSecond} meter is printed alongside.
 *
 * <pre>
 * java -cp bench/target/bench.jar EventProducer --events 3000000
 * </pre>
 *
 * Options: --bootstrap (localhost:9094) --events (3,000,000) --threads (4) --click-rate (0.05)
 * --dup-rate (0.01) --campaigns (100) --experiment (bench-<epoch seconds>)
 * --flink (http://localhost:8081, "none" to skip measuring).
 */
public class EventProducer {

    static final Pattern JOB_ID = Pattern.compile("\"jid\":\"([0-9a-f]+)\"[^}]*?\"state\":\"RUNNING\"");
    static final Pattern NUMBER = Pattern.compile("\"(?:sum|value)\":\"?([0-9.Ee+-]+)\"?");

    public static void main(String[] args) throws Exception {
        String bootstrap = arg(args, "--bootstrap", "localhost:9094");
        long events = Long.parseLong(arg(args, "--events", "3000000"));
        int threads = Integer.parseInt(arg(args, "--threads", "4"));
        double clickRate = Double.parseDouble(arg(args, "--click-rate", "0.05"));
        double dupRate = Double.parseDouble(arg(args, "--dup-rate", "0.01"));
        int campaigns = Integer.parseInt(arg(args, "--campaigns", "100"));
        String flink = arg(args, "--flink", "http://localhost:8081");
        String experiment = arg(args, "--experiment", "bench-" + System.currentTimeMillis() / 1000);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(256 * 1024));
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, Long.toString(128L * 1024 * 1024));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        FlinkProbe probe = "none".equals(flink) ? null : new FlinkProbe(flink);
        double baseline = probe == null ? 0 : probe.settledRecordsIn();

        AtomicLong sent = new AtomicLong();
        AtomicLong impressions = new AtomicLong();
        AtomicLong clicks = new AtomicLong();
        AtomicLong duplicates = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        List<double[]> samples = new ArrayList<>();

        System.out.printf("Producing %,d events to %s with %d threads (experiment %s, clicks %.0f%%, duplicates %.0f%%)%n",
                events, bootstrap, threads, experiment, clickRate * 100, dupRate * 100);
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Thread w = Thread.ofPlatform().start(() -> {
                    ThreadLocalRandom rnd = ThreadLocalRandom.current();
                    while (sent.get() < events) {
                        String impressionId = UUID.randomUUID().toString();
                        String campaign = String.format("bench-cmp-%03d", 1 + rnd.nextInt(campaigns));
                        String ad = campaign.replace("cmp", "ad") + (rnd.nextBoolean() ? "-a" : "-b");
                        String variant = rnd.nextBoolean() ? "A" : "B";
                        boolean click = rnd.nextDouble() < clickRate;
                        String type = click ? "click" : "impression";
                        long cost = click ? 200_000 + rnd.nextInt(2_800_000) : 0;
                        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"" + type
                                + "\",\"impressionId\":\"" + impressionId + "\",\"adId\":\"" + ad
                                + "\",\"campaignId\":\"" + campaign + "\",\"experimentId\":\"" + experiment + "\",\"variant\":\""
                                + variant + "\",\"timestamp\":" + System.currentTimeMillis()
                                + ",\"costMicros\":" + cost + "}";
                        String topic = click ? "ad-clicks" : "ad-impressions";
                        int copies = rnd.nextDouble() < dupRate ? 2 : 1;
                        for (int c = 0; c < copies; c++) {
                            producer.send(new ProducerRecord<>(topic, impressionId, json), (md, e) -> {
                                if (e != null) {
                                    failed.incrementAndGet();
                                }
                            });
                            sent.incrementAndGet();
                        }
                        (click ? clicks : impressions).incrementAndGet();
                        if (copies == 2) {
                            duplicates.incrementAndGet();
                        }
                    }
                });
                workers.add(w);
            }
            // Sample Flink while producing.
            while (workers.stream().anyMatch(Thread::isAlive)) {
                sample(probe, baseline, start, samples);
                Thread.sleep(1000);
            }
            producer.flush();
        }
        double produceSeconds = (System.nanoTime() - start) / 1e9;
        System.out.printf("Produced %,d events (%,d unique impressions, %,d unique clicks, %,d duplicates, %,d failed) "
                + "in %.1fs = %,.0f events/s%n", sent.get(), impressions.get(), clicks.get(), duplicates.get(),
                failed.get(), produceSeconds, sent.get() / produceSeconds);
        System.out.printf("Once the last 1-minute window closes, the report should show exactly the unique counts:%n"
                + "  curl localhost:8080/report/experiment/%s%n", experiment);

        if (probe == null) {
            return;
        }
        // Keep sampling until Flink has consumed everything (or stalls).
        long target = sent.get();
        double lastCount = -1;
        int stalled = 0;
        while (stalled < 15) {
            double[] s = sample(probe, baseline, start, samples);
            if (s[1] >= target) {
                break;
            }
            stalled = s[1] == lastCount ? stalled + 1 : 0;
            lastCount = s[1];
            Thread.sleep(1000);
        }
        report(samples, target);
    }

    static double[] sample(FlinkProbe probe, double baseline, long start, List<double[]> samples) throws Exception {
        if (probe == null) {
            return new double[] {0, 0, 0};
        }
        double[] s = {(System.nanoTime() - start) / 1e9, probe.recordsIn() - baseline, probe.recordsInPerSecond()};
        samples.add(s);
        System.out.printf("  t=%5.1fs  flink consumed %,12.0f   numRecordsInPerSecond (60s avg) %,9.0f%n", s[0], s[1], s[2]);
        return s;
    }

    static void report(List<double[]> samples, long target) {
        double[] lo = null;
        double[] hi = null;
        for (double[] s : samples) {
            if (lo == null && s[1] >= 0.10 * target) {
                lo = s;
            }
            if (hi == null && s[1] >= 0.90 * target) {
                hi = s;
            }
        }
        double last = samples.getLast()[1];
        System.out.println();
        System.out.printf("Flink consumed      %,.0f of %,d events%n", last, target);
        if (lo != null && hi != null && hi[0] > lo[0]) {
            System.out.printf("sustained rate      %,.0f events/s (10%%-90%% of events, %.0fs window)%n",
                    (hi[1] - lo[1]) / (hi[0] - lo[0]), hi[0] - lo[0]);
        }
        double peak = samples.stream().mapToDouble(s -> s[2]).max().orElse(0);
        System.out.printf("peak numRecordsInPerSecond  %,.0f events/s (Flink's 60s moving average)%n", peak);
    }

    /** Reads the dedup operator's input metrics from the Flink REST API. */
    static final class FlinkProbe {
        private final HttpClient http = HttpClient.newHttpClient();
        private final String base;
        private final String vertexUrl;

        FlinkProbe(String base) throws Exception {
            this.base = base;
            Matcher job = JOB_ID.matcher(get("/jobs/overview"));
            if (!job.find()) {
                throw new IllegalStateException("no RUNNING Flink job at " + base);
            }
            String jobId = job.group(1);
            String plan = get("/jobs/" + jobId);
            Matcher v = Pattern.compile("\"id\":\"([0-9a-f]+)\",\"slotSharingGroupId\":\"[^\"]*\",\"name\":\"[^\"]*dedup-by-event-id")
                    .matcher(plan);
            if (!v.find()) {
                v = Pattern.compile("\"id\":\"([0-9a-f]+)\",\"name\":\"[^\"]*dedup-by-event-id").matcher(plan);
                if (!v.find()) {
                    throw new IllegalStateException("dedup-by-event-id vertex not found in job " + jobId);
                }
            }
            this.vertexUrl = "/jobs/" + jobId + "/vertices/" + v.group(1) + "/subtasks/metrics";
        }

        /** Waits until the counter stops moving (no traffic, metrics cache refreshed) and returns it. */
        double settledRecordsIn() throws Exception {
            double previous = -1;
            for (int i = 0; i < 30; i++) {
                double now = recordsIn();
                if (now == previous) {
                    return now;
                }
                previous = now;
                Thread.sleep(1500);
            }
            return previous;
        }

        double recordsIn() throws Exception {
            return metric("numRecordsIn");
        }

        double recordsInPerSecond() throws Exception {
            return metric("numRecordsInPerSecond");
        }

        private double metric(String name) throws Exception {
            Matcher m = NUMBER.matcher(get(vertexUrl + "?get=" + name + "&agg=sum"));
            return m.find() ? Double.parseDouble(m.group(1)) : 0;
        }

        private String get(String path) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path)).GET().build();
            return http.send(req, HttpResponse.BodyHandlers.ofString()).body();
        }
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
