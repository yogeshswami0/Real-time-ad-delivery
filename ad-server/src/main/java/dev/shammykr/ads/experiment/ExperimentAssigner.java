package dev.shammykr.ads.experiment;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import org.springframework.stereotype.Component;

import dev.shammykr.ads.AdServerProperties;

/**
 * Assigns users to A/B variants of the ranking experiment.
 *
 * <p>The bucket is a hash of {@code experimentId + ":" + userId}, so a user always lands in the same
 * variant for a given experiment (on every server and after restarts), while a new experiment id
 * reshuffles users independently of earlier experiments.
 */
@Component
public class ExperimentAssigner {

    private static final int BUCKETS = 10_000;

    private final String experimentId;
    private final int variantBPercent;
    private final int variantBBuckets;

    public ExperimentAssigner(AdServerProperties props) {
        int percent = props.experiment().variantBPercent();
        if (percent < 0 || percent > 100) {
            throw new IllegalArgumentException("ads.experiment.variant-b-percent must be 0-100, got " + percent);
        }
        this.experimentId = props.experiment().id();
        this.variantBPercent = percent;
        this.variantBBuckets = percent * (BUCKETS / 100);
    }

    public String experimentId() {
        return experimentId;
    }

    public int variantBPercent() {
        return variantBPercent;
    }

    public int variantBBuckets() {
        return variantBBuckets;
    }

    public int bucketFor(String userId) {
        return bucket(experimentId, userId);
    }

    public Variant assign(String userId) {
        return bucket(experimentId, userId) < variantBBuckets ? Variant.B : Variant.A;
    }

    static int bucket(String experimentId, String userId) {
        byte[] digest = sha256().digest((experimentId + ":" + userId).getBytes(StandardCharsets.UTF_8));
        long prefix = ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
        return (int) Long.remainderUnsigned(prefix, BUCKETS);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every JVM", e);
        }
    }

    /** A ranks by bid x predicted CTR (expected revenue per impression); B ranks by bid alone. */
    public enum Variant {
        A, B
    }
}
