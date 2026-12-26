package dev.shammykr.ads.stream;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * Counts for one (scope id, variant) over one tumbling window, where the scope is a campaign or an
 * experiment. A Flink POJO.
 */
public class WindowAggregate {

    public static final String CAMPAIGN = "campaign";
    public static final String EXPERIMENT = "experiment";

    public String scope;
    public String scopeId;
    public String variant;
    public long windowStart;
    public long windowEnd;
    public long impressions;
    public long clicks;
    public long spendMicros;

    public WindowAggregate() {
    }

    public double ctr() {
        return impressions == 0 ? 0.0 : (double) clicks / impressions;
    }

    @Override
    public String toString() {
        return scope + ":" + scopeId + ":" + variant + "@" + windowStart
                + " impressions=" + impressions + " clicks=" + clicks + " spendMicros=" + spendMicros;
    }

    /** The window key: scope id and variant joined with '|'. */
    public static String key(String scopeId, String variant) {
        return scopeId + "|" + variant;
    }

    /** Running counts for a window: {impressions, clicks, spendMicros}. */
    public static class Counts implements AggregateFunction<AdEvent, long[], long[]> {
        @Override
        public long[] createAccumulator() {
            return new long[3];
        }

        @Override
        public long[] add(AdEvent e, long[] acc) {
            if (AdEvent.CLICK.equals(e.eventType)) {
                acc[1]++;
            } else {
                acc[0]++;
            }
            acc[2] += e.costMicros;
            return acc;
        }

        @Override
        public long[] getResult(long[] acc) {
            return acc;
        }

        @Override
        public long[] merge(long[] a, long[] b) {
            return new long[] {a[0] + b[0], a[1] + b[1], a[2] + b[2]};
        }
    }

    /** Turns a window's counts into a {@link WindowAggregate} carrying the key and window bounds. */
    public static class Emit extends ProcessWindowFunction<long[], WindowAggregate, String, TimeWindow> {
        private final String scope;

        public Emit(String scope) {
            this.scope = scope;
        }

        @Override
        public void process(String key, Context ctx, Iterable<long[]> counts, Collector<WindowAggregate> out) {
            long[] c = counts.iterator().next();
            int sep = key.lastIndexOf('|');
            WindowAggregate agg = new WindowAggregate();
            agg.scope = scope;
            agg.scopeId = key.substring(0, sep);
            agg.variant = key.substring(sep + 1);
            agg.windowStart = ctx.window().getStart();
            agg.windowEnd = ctx.window().getEnd();
            agg.impressions = c[0];
            agg.clicks = c[1];
            agg.spendMicros = c[2];
            out.collect(agg);
        }
    }
}
