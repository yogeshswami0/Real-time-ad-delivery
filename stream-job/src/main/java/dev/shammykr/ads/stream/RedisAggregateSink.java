package dev.shammykr.ads.stream;

import java.util.Map;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;

/**
 * Writes window aggregates to Redis. For scope {@code s}, id {@code id} and window start {@code t}
 * (epoch ms):
 *
 * <pre>
 * agg:s:id:t        HASH  {variant}:impressions, {variant}:clicks, {variant}:spend_micros
 * agg:s:id:windows  ZSET  member t, score t   (index of the windows that exist)
 * </pre>
 *
 * Writes are idempotent overwrites (HSET, ZADD), so a window re-emitted after a job restart or a
 * late firing replaces the earlier value instead of double counting. Keys expire after the TTL.
 * The reporting API reads this layout (ad-server ReportService).
 */
public class RedisAggregateSink implements Sink<WindowAggregate> {

    private final String host;
    private final int port;
    private final long ttlSeconds;

    public RedisAggregateSink(String host, int port, long ttlSeconds) {
        this.host = host;
        this.port = port;
        this.ttlSeconds = ttlSeconds;
    }

    @Override
    public SinkWriter<WindowAggregate> createWriter(WriterInitContext context) {
        return new Writer(new Jedis(host, port), ttlSeconds);
    }

    static String windowKey(String scope, String id, long windowStart) {
        return "agg:" + scope + ":" + id + ":" + windowStart;
    }

    static String indexKey(String scope, String id) {
        return "agg:" + scope + ":" + id + ":windows";
    }

    private static final class Writer implements SinkWriter<WindowAggregate> {
        private final Jedis jedis;
        private final long ttlSeconds;

        Writer(Jedis jedis, long ttlSeconds) {
            this.jedis = jedis;
            this.ttlSeconds = ttlSeconds;
        }

        @Override
        public void write(WindowAggregate agg, Context context) {
            String windowKey = windowKey(agg.scope, agg.scopeId, agg.windowStart);
            String indexKey = indexKey(agg.scope, agg.scopeId);
            String v = agg.variant;
            Pipeline p = jedis.pipelined();
            p.hset(windowKey, Map.of(
                    v + ":impressions", Long.toString(agg.impressions),
                    v + ":clicks", Long.toString(agg.clicks),
                    v + ":spend_micros", Long.toString(agg.spendMicros)));
            p.expire(windowKey, ttlSeconds);
            p.zadd(indexKey, agg.windowStart, Long.toString(agg.windowStart));
            p.zremrangeByScore(indexKey, Double.NEGATIVE_INFINITY, agg.windowStart - ttlSeconds * 1000.0);
            p.expire(indexKey, ttlSeconds);
            p.sync();
        }

        @Override
        public void flush(boolean endOfInput) {
            // Every write is synced immediately.
        }

        @Override
        public void close() {
            jedis.close();
        }
    }
}
