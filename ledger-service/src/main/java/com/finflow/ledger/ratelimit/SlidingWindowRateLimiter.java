package com.finflow.ledger.ratelimit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class SlidingWindowRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(SlidingWindowRateLimiter.class);

    private final long windowDurationMillis;
    private final int maxRequests;
    private final Map<String, Deque<Long>> accountWindows = new ConcurrentHashMap<>();

    public SlidingWindowRateLimiter(
            @Value("${finflow.rate-limiter.window-seconds:60}") long windowSeconds,
            @Value("${finflow.rate-limiter.max-requests:5}") int maxRequests
    ) {
        this.windowDurationMillis = Duration.ofSeconds(windowSeconds).toMillis();
        this.maxRequests = maxRequests;
    }

    /**
     * Determines whether a transaction from the given account is permitted under the sliding window rate limit.
     * If permitted, records the timestamp in the account's window history.
     *
     * @param accountId Bank account identifier
     * @param timestamp Event timestamp
     * @return true if permitted (<= maxRequests in the sliding window), false if rate limit exceeded (> maxRequests)
     */
    public boolean allowTransaction(String accountId, Instant timestamp) {
        Objects.requireNonNull(accountId, "accountId must not be null");
        long nowMillis = (timestamp != null ? timestamp : Instant.now()).toEpochMilli();
        long windowStart = nowMillis - windowDurationMillis;

        Deque<Long> window = accountWindows.computeIfAbsent(accountId, k -> new ArrayDeque<>());

        synchronized (window) {
            // Evict timestamps older than the sliding window threshold
            while (!window.isEmpty() && window.peekFirst() < windowStart) {
                window.pollFirst();
            }

            if (window.size() >= maxRequests) {
                log.warn("Rate limit exceeded for account [{}]: {} requests in last {}ms (max: {})",
                        accountId, window.size(), windowDurationMillis, maxRequests);
                return false;
            }

            window.addLast(nowMillis);
            log.debug("Rate limit pass for account [{}]: {}/{} requests in window",
                    accountId, window.size(), maxRequests);
            return true;
        }
    }

    /**
     * Returns the current active count of transactions within the sliding window for an account.
     */
    public int getCurrentCount(String accountId, Instant timestamp) {
        if (accountId == null) {
            return 0;
        }
        Deque<Long> window = accountWindows.get(accountId);
        if (window == null) {
            return 0;
        }

        long nowMillis = (timestamp != null ? timestamp : Instant.now()).toEpochMilli();
        long windowStart = nowMillis - windowDurationMillis;

        synchronized (window) {
            while (!window.isEmpty() && window.peekFirst() < windowStart) {
                window.pollFirst();
            }
            return window.size();
        }
    }

    /**
     * Resets the rate limiter state for all accounts.
     */
    public void reset() {
        accountWindows.clear();
    }

    /**
     * Resets the rate limiter state for a specific account.
     */
    public void reset(String accountId) {
        if (accountId != null) {
            accountWindows.remove(accountId);
        }
    }

    public long getWindowDurationMillis() {
        return windowDurationMillis;
    }

    public int getMaxRequests() {
        return maxRequests;
    }
}
