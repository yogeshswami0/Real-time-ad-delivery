package dev.shammykr.ads.serving;

import java.time.Clock;
import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Component;

/**
 * Tracks today's spend per campaign (UTC day) so exhausted campaigns stop serving.
 *
 * <p>Campaigns pay per click, so spend grows when a click is accepted. State lives in this process:
 * it is reset at UTC midnight and on restart, and is not shared between ad-server replicas.
 */
@Component
public class BudgetTracker {

    private final Clock clock = Clock.systemUTC();
    private volatile Day today = new Day(LocalDate.now(clock));

    public boolean hasBudget(String campaignId, long dailyBudgetMicros) {
        AtomicLong spent = current().spentMicros().get(campaignId);
        return spent == null || spent.get() < dailyBudgetMicros;
    }

    public void charge(String campaignId, long micros) {
        current().spentMicros().computeIfAbsent(campaignId, k -> new AtomicLong()).addAndGet(micros);
    }

    public long spentTodayMicros(String campaignId) {
        AtomicLong spent = current().spentMicros().get(campaignId);
        return spent == null ? 0 : spent.get();
    }

    private Day current() {
        Day day = today;
        LocalDate now = LocalDate.now(clock);
        if (!day.date().equals(now)) {
            synchronized (this) {
                if (!today.date().equals(now)) {
                    today = new Day(now);
                }
                day = today;
            }
        }
        return day;
    }

    private record Day(LocalDate date, Map<String, AtomicLong> spentMicros) {
        Day(LocalDate date) {
            this(date, new ConcurrentHashMap<>());
        }
    }
}
