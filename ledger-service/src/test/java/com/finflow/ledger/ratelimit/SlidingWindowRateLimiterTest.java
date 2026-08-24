package com.finflow.ledger.ratelimit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SlidingWindowRateLimiterTest {

    private SlidingWindowRateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        // 60s window, max 5 requests
        rateLimiter = new SlidingWindowRateLimiter(60, 5);
    }

    @Nested
    @DisplayName("Single-Account Sliding Window Behavior")
    class SingleAccountTests {

        @Test
        @DisplayName("Should allow first 5 transactions within 60-second window")
        void shouldAllowFirstFiveTransactions() {
            String account = "ACC-SINGLE-1";
            Instant baseTime = Instant.parse("2026-08-24T10:00:00Z");

            for (int i = 0; i < 5; i++) {
                Instant txTime = baseTime.plusSeconds(i * 10);
                boolean allowed = rateLimiter.allowTransaction(account, txTime);
                assertThat(allowed).as("Transaction %d should be allowed", i + 1).isTrue();
            }

            assertThat(rateLimiter.getCurrentCount(account, baseTime.plusSeconds(40))).isEqualTo(5);
        }

        @Test
        @DisplayName("Should reject 6th transaction within the 60-second sliding window")
        void shouldRejectSixthTransactionInWindow() {
            String account = "ACC-SINGLE-2";
            Instant baseTime = Instant.parse("2026-08-24T10:00:00Z");

            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, baseTime.plusSeconds(i * 5))).isTrue();
            }

            // 6th transaction at t = 25s (still within 60s window)
            boolean allowed = rateLimiter.allowTransaction(account, baseTime.plusSeconds(25));
            assertThat(allowed).as("6th transaction within 60s window must be rejected").isFalse();
            assertThat(rateLimiter.getCurrentCount(account, baseTime.plusSeconds(25))).isEqualTo(5);
        }

        @Test
        @DisplayName("Should allow transaction once oldest event slides out of 60-second window")
        void shouldAllowTransactionAfterWindowSlides() {
            String account = "ACC-SINGLE-3";
            Instant baseTime = Instant.parse("2026-08-24T10:00:00Z");

            // t = 0s, 10s, 20s, 30s, 40s (5 transactions)
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, baseTime.plusSeconds(i * 10))).isTrue();
            }

            // 6th transaction at t = 50s (rejected)
            assertThat(rateLimiter.allowTransaction(account, baseTime.plusSeconds(50))).isFalse();

            // At t = 61s, 1st transaction (at t = 0s) has slid out of [1s, 61s] window
            boolean allowedAt61 = rateLimiter.allowTransaction(account, baseTime.plusSeconds(61));
            assertThat(allowedAt61).as("Transaction at t=61s should be allowed after slide").isTrue();
        }
    }

    @Nested
    @DisplayName("Multi-Account Isolation & State Management")
    class MultiAccountAndStateTests {

        @Test
        @DisplayName("Should maintain strict rate limiting isolation between distinct accounts")
        void shouldIsolateAccounts() {
            String accountA = "ACC-ALPHA";
            String accountB = "ACC-BETA";
            Instant baseTime = Instant.parse("2026-08-24T10:00:00Z");

            // Account A exhausts limit
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(accountA, baseTime.plusSeconds(i))).isTrue();
            }
            assertThat(rateLimiter.allowTransaction(accountA, baseTime.plusSeconds(10))).isFalse();

            // Account B should still be allowed all 5 transactions
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(accountB, baseTime.plusSeconds(i)))
                        .as("Account B transaction %d should be allowed independently", i + 1)
                        .isTrue();
            }
            assertThat(rateLimiter.allowTransaction(accountB, baseTime.plusSeconds(10))).isFalse();
        }

        @Test
        @DisplayName("Should reset account limit when reset(accountId) is called")
        void shouldResetSpecificAccount() {
            String account = "ACC-RESET-1";
            Instant now = Instant.now();

            for (int i = 0; i < 5; i++) {
                rateLimiter.allowTransaction(account, now);
            }
            assertThat(rateLimiter.allowTransaction(account, now)).isFalse();

            rateLimiter.reset(account);
            assertThat(rateLimiter.allowTransaction(account, now)).isTrue();
        }

        @Test
        @DisplayName("Should reset all accounts when reset() is called")
        void shouldResetAllAccounts() {
            String account1 = "ACC-R1";
            String account2 = "ACC-R2";
            Instant now = Instant.now();

            for (int i = 0; i < 5; i++) {
                rateLimiter.allowTransaction(account1, now);
                rateLimiter.allowTransaction(account2, now);
            }
            assertThat(rateLimiter.allowTransaction(account1, now)).isFalse();
            assertThat(rateLimiter.allowTransaction(account2, now)).isFalse();

            rateLimiter.reset();

            assertThat(rateLimiter.allowTransaction(account1, now)).isTrue();
            assertThat(rateLimiter.allowTransaction(account2, now)).isTrue();
        }

        @Test
        @DisplayName("Should return 0 current count for unknown or null account")
        void shouldReturnZeroForUnknownAccount() {
            assertThat(rateLimiter.getCurrentCount("UNKNOWN", Instant.now())).isEqualTo(0);
            assertThat(rateLimiter.getCurrentCount(null, Instant.now())).isEqualTo(0);
        }

        @Test
        @DisplayName("Should handle null timestamp by defaulting to Instant.now()")
        void shouldHandleNullTimestampInAllowAndCount() {
            String account = "ACC-NULL-TS";
            assertThat(rateLimiter.allowTransaction(account, null)).isTrue();
            assertThat(rateLimiter.getCurrentCount(account, null)).isEqualTo(1);
        }

        @Test
        @DisplayName("Should handle reset with null account gracefully")
        void shouldHandleResetWithNullAccount() {
            rateLimiter.reset((String) null); // should not throw
        }

        @Test
        @DisplayName("Should correctly expose configuration getters")
        void shouldExposeConfigurationGetters() {
            assertThat(rateLimiter.getWindowDurationMillis()).isEqualTo(60000L);
            assertThat(rateLimiter.getMaxRequests()).isEqualTo(5);
        }

        @Test
        @DisplayName("Should throw NullPointerException when accountId is null on allowTransaction")
        void shouldThrowOnNullAccount() {
            assertThatThrownBy(() -> rateLimiter.allowTransaction(null, Instant.now()))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Nested
    @DisplayName("High Concurrency Stress Tests")
    class ConcurrencyStressTests {

        @Test
        @DisplayName("Should permit exactly 5 transactions and reject all others under concurrent flood on single account")
        void shouldEnforceLimitUnderHighConcurrency() throws Exception {
            String account = "ACC-CONCURRENT";
            int threadCount = 30;
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            Instant fixedTime = Instant.parse("2026-08-24T12:00:00Z");
            AtomicInteger allowedCount = new AtomicInteger(0);
            AtomicInteger rejectedCount = new AtomicInteger(0);

            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        boolean allowed = rateLimiter.allowTransaction(account, fixedTime);
                        if (allowed) {
                            allowedCount.incrementAndGet();
                        } else {
                            rejectedCount.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(allowedCount.get()).isEqualTo(5);
            assertThat(rejectedCount.get()).isEqualTo(threadCount - 5);
        }
    }
}
