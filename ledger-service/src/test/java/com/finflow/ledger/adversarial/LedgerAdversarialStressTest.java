package com.finflow.ledger.adversarial;

import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.ledger.ratelimit.SlidingWindowRateLimiter;
import com.finflow.ledger.repository.LedgerRepository;
import com.finflow.ledger.service.DefaultValidationEngine;
import com.finflow.ledger.service.ValidationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Adversarial Stress & Boundary Challenge Suite - Ledger Service")
public class LedgerAdversarialStressTest {

    private SlidingWindowRateLimiter rateLimiter;
    private LedgerRepository mockRepository;
    private DefaultValidationEngine validationEngine;
    private final BigDecimal maxAmount = new BigDecimal("10000.00");

    @BeforeEach
    void setUp() {
        rateLimiter = new SlidingWindowRateLimiter(60, 5);
        mockRepository = Mockito.mock(LedgerRepository.class);
        validationEngine = new DefaultValidationEngine(mockRepository, rateLimiter, maxAmount);
    }

    private TransactionCreatedEvent buildEvent(UUID id, String accountId, String amount, Instant timestamp) {
        return new TransactionCreatedEvent(
                id != null ? id : UUID.randomUUID(),
                accountId,
                new BigDecimal(amount),
                "USD",
                TransactionType.DEBIT,
                timestamp != null ? timestamp : Instant.now(),
                TransactionStatus.PENDING
        );
    }

    @Nested
    @DisplayName("1. Amount Boundary & Precision Adversarial Challenges")
    class AmountBoundaryChallenges {

        @ParameterizedTest(name = "Non-positive boundary value [{0}] -> REJECT")
        @ValueSource(strings = {
                "0.00",
                "0",
                "-0.01",
                "-0.00001",
                "-10000.00",
                "-999999999999.99"
        })
        @DisplayName("Challenge: Rejection of zero and negative amounts at critical boundaries")
        void shouldRejectZeroAndNegativeBoundaries(String amountStr) {
            TransactionCreatedEvent event = buildEvent(UUID.randomUUID(), "ACC-CHAL-1", amountStr, Instant.now());
            when(mockRepository.existsById(event.id())).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());

            // Rate limiter must NOT be consumed by invalid amounts
            assertThat(rateLimiter.getCurrentCount("ACC-CHAL-1", Instant.now())).isEqualTo(0);
        }

        @ParameterizedTest(name = "Exceeding boundary value [{0}] -> REJECT")
        @ValueSource(strings = {
                "10000.01",
                "10000.0001",
                "10000.000000001",
                "10000.001",
                "10001.00",
                "50000.00",
                "1000000000000.00"
        })
        @DisplayName("Challenge: Rejection of amounts strictly greater than 10000.00 at fractional boundaries")
        void shouldRejectExceedingBoundaries(String amountStr) {
            TransactionCreatedEvent event = buildEvent(UUID.randomUUID(), "ACC-CHAL-2", amountStr, Instant.now());
            when(mockRepository.existsById(event.id())).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription());

            // Rate limiter must NOT be consumed by invalid amounts
            assertThat(rateLimiter.getCurrentCount("ACC-CHAL-2", Instant.now())).isEqualTo(0);
        }

        @ParameterizedTest(name = "Valid boundary value [{0}] -> PASS")
        @CsvSource({
                "0.01",
                "0.0001",
                "1.00",
                "5000.50",
                "9999.99",
                "10000.00",
                "10000.0000"
        })
        @DisplayName("Challenge: Acceptance of valid amounts up to and including exactly 10000.00 (scale invariant)")
        void shouldAcceptValidBoundaryAmounts(String amountStr) {
            TransactionCreatedEvent event = buildEvent(UUID.randomUUID(), "ACC-CHAL-3", amountStr, Instant.now());
            when(mockRepository.existsById(event.id())).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isTrue();
            assertThat(result.status()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(result.rejectionReason()).isNull();
        }
    }

    @Nested
    @DisplayName("2. Sliding Window Rate Limiter Concurrency & Flood Challenges")
    class ConcurrencyChallenges {

        @Test
        @DisplayName("Challenge: 100 concurrent threads attacking single account simultaneously")
        void shouldHandle100ConcurrentThreadsSingleAccount() throws Exception {
            String account = "ACC-FLOOD-100";
            int threadCount = 100;
            ExecutorService executor = Executors.newFixedThreadPool(32);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            Instant fixedTime = Instant.parse("2026-08-24T12:00:00Z");
            AtomicInteger allowedCount = new AtomicInteger(0);
            AtomicInteger rejectedCount = new AtomicInteger(0);
            ConcurrentLinkedQueue<Boolean> results = new ConcurrentLinkedQueue<>();

            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        boolean allowed = rateLimiter.allowTransaction(account, fixedTime);
                        results.add(allowed);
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
            startLatch.countDown(); // Release all threads at once

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(allowedCount.get())
                    .as("Exactly 5 transactions must be permitted")
                    .isEqualTo(5);
            assertThat(rejectedCount.get())
                    .as("Exactly 95 transactions must be rejected")
                    .isEqualTo(95);
            assertThat(rateLimiter.getCurrentCount(account, fixedTime))
                    .as("Final window size must be 5")
                    .isEqualTo(5);
        }

        @Test
        @DisplayName("Challenge: 20 accounts attacked simultaneously by 20 threads each (400 threads total)")
        void shouldHandleMultiAccountHighConcurrencyWithoutInterference() throws Exception {
            int accountCount = 20;
            int threadsPerAccount = 20;
            int totalThreads = accountCount * threadsPerAccount;

            ExecutorService executor = Executors.newFixedThreadPool(40);
            CountDownLatch readyLatch = new CountDownLatch(totalThreads);
            CountDownLatch startLatch = new CountDownLatch(1);

            Instant fixedTime = Instant.parse("2026-08-24T14:30:00Z");
            ConcurrentHashMapCounter accountAllowed = new ConcurrentHashMapCounter();
            ConcurrentHashMapCounter accountRejected = new ConcurrentHashMapCounter();

            List<Future<?>> futures = new ArrayList<>();
            for (int a = 0; a < accountCount; a++) {
                final String accountId = "ACC-PARALLEL-" + a;
                for (int t = 0; t < threadsPerAccount; t++) {
                    futures.add(executor.submit(() -> {
                        readyLatch.countDown();
                        try {
                            startLatch.await();
                            boolean allowed = rateLimiter.allowTransaction(accountId, fixedTime);
                            if (allowed) {
                                accountAllowed.increment(accountId);
                            } else {
                                accountRejected.increment(accountId);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }));
                }
            }

            readyLatch.await(10, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            executor.shutdown();

            // Verify every single account got exactly 5 allowed and 15 rejected
            for (int a = 0; a < accountCount; a++) {
                String accountId = "ACC-PARALLEL-" + a;
                assertThat(accountAllowed.get(accountId))
                        .as("Account %s allowed count", accountId)
                        .isEqualTo(5);
                assertThat(accountRejected.get(accountId))
                        .as("Account %s rejected count", accountId)
                        .isEqualTo(15);
            }
        }
    }

    @Nested
    @DisplayName("3. Sliding Window Exact Timing & Eviction Challenges")
    class SlidingWindowEvictionChallenges {

        @Test
        @DisplayName("Challenge: Millisecond-precision boundary eviction (60,000ms vs 60,001ms)")
        void shouldEvictAtExactMillisecondBoundary() {
            String account = "ACC-PRECISION-TIME";
            Instant t0 = Instant.parse("2026-08-24T00:00:00.000Z");

            // Fill 5 slots at t0
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, t0)).isTrue();
            }

            // At t0 + 59,999ms -> inside window, must reject
            Instant t59999 = t0.plusMillis(59999);
            assertThat(rateLimiter.allowTransaction(account, t59999))
                    .as("At t+59999ms, transaction must be rejected")
                    .isFalse();

            // At t0 + 60,000ms -> [t0, t0+60000ms] is exactly 60,000ms window, t0 not older than windowStart (t0 >= windowStart), must reject
            Instant t60000 = t0.plusMillis(60000);
            assertThat(rateLimiter.allowTransaction(account, t60000))
                    .as("At t+60000ms, windowStart == t0, so t0 is still in window and transaction must be rejected")
                    .isFalse();

            // At t0 + 60,001ms -> windowStart is t0 + 1ms > t0, so all 5 t0 events are older and evicted!
            Instant t60001 = t0.plusMillis(60001);
            assertThat(rateLimiter.allowTransaction(account, t60001))
                    .as("At t+60001ms, t0 events are evicted and transaction must be permitted")
                    .isTrue();

            assertThat(rateLimiter.getCurrentCount(account, t60001)).isEqualTo(1);
        }

        @Test
        @DisplayName("Challenge: Rolling window partial eviction")
        void shouldHandleRollingPartialEviction() {
            String account = "ACC-ROLLING-EVICT";
            Instant t0 = Instant.parse("2026-08-24T08:00:00Z");

            // Timestamps: t0, t0+10s, t0+20s, t0+30s, t0+40s
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(i * 10))).isTrue();
            }

            // At t0 + 50s: 5 transactions in [t0-10s, t0+50s] -> reject
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(50))).isFalse();

            // At t0 + 61s: t0 is evicted (window contains 10s, 20s, 30s, 40s -> 4 items), 1 allowed
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(61))).isTrue();
            // Now window has 10s, 20s, 30s, 40s, 61s -> 5 items. 2nd request at t0+61s must reject
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(61))).isFalse();

            // At t0 + 71s: t0+10s is evicted (window contains 20s, 30s, 40s, 61s -> 4 items), 1 allowed
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(71))).isTrue();
            // Window now has 20s, 30s, 40s, 61s, 71s -> 5 items
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(71))).isFalse();

            // At t0 + 101s: 20s, 30s, 40s are all evicted. Window contains only 61s and 71s (2 items).
            // Should allow 3 more transactions at t0 + 101s
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(101))).isTrue(); // item 3
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(101))).isTrue(); // item 4
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(101))).isTrue(); // item 5
            assertThat(rateLimiter.allowTransaction(account, t0.plusSeconds(101))).isFalse(); // item 6 rejected
        }

        @Test
        @DisplayName("Challenge: Huge time jump eviction")
        void shouldEvictEntireWindowOnHugeTimeJump() {
            String account = "ACC-TIME-JUMP";
            Instant t0 = Instant.parse("2026-08-24T00:00:00Z");

            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, t0)).isTrue();
            }
            assertThat(rateLimiter.allowTransaction(account, t0)).isFalse();

            // Jump forward 1 day
            Instant nextDay = t0.plusSeconds(86400);
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(account, nextDay.plusSeconds(i)))
                        .as("Next day transaction %d must be allowed", i + 1)
                        .isTrue();
            }
            assertThat(rateLimiter.allowTransaction(account, nextDay.plusSeconds(10))).isFalse();
        }
    }

    @Nested
    @DisplayName("4. Multi-Account Isolation & Selective Reset Challenges")
    class MultiAccountIsolationChallenges {

        @Test
        @DisplayName("Challenge: Exhausting quota on Account A does not affect Account B, C, D")
        void shouldEnsureZeroCrosstalkAcrossMultipleAccounts() {
            String accA = "ACC-ISO-A";
            String accB = "ACC-ISO-B";
            String accC = "ACC-ISO-C";
            Instant now = Instant.now();

            // Account A exhausts quota
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(accA, now)).isTrue();
            }
            assertThat(rateLimiter.allowTransaction(accA, now)).isFalse();

            // Account B has 3 transactions
            for (int i = 0; i < 3; i++) {
                assertThat(rateLimiter.allowTransaction(accB, now)).isTrue();
            }
            assertThat(rateLimiter.getCurrentCount(accB, now)).isEqualTo(3);

            // Account C has full 5 transactions available
            for (int i = 0; i < 5; i++) {
                assertThat(rateLimiter.allowTransaction(accC, now)).isTrue();
            }
            assertThat(rateLimiter.allowTransaction(accC, now)).isFalse();

            // Verify counts
            assertThat(rateLimiter.getCurrentCount(accA, now)).isEqualTo(5);
            assertThat(rateLimiter.getCurrentCount(accB, now)).isEqualTo(3);
            assertThat(rateLimiter.getCurrentCount(accC, now)).isEqualTo(5);

            // Resetting Account A only restores Account A
            rateLimiter.reset(accA);
            assertThat(rateLimiter.getCurrentCount(accA, now)).isEqualTo(0);
            assertThat(rateLimiter.getCurrentCount(accB, now)).isEqualTo(3);
            assertThat(rateLimiter.getCurrentCount(accC, now)).isEqualTo(5);

            // Account A can now transact again
            assertThat(rateLimiter.allowTransaction(accA, now)).isTrue();
            // Account C is still blocked
            assertThat(rateLimiter.allowTransaction(accC, now)).isFalse();
        }
    }

    @Nested
    @DisplayName("5. Rule Evaluation Priority & Side-Effect Isolation Challenges")
    class RulePriorityChallenges {

        @Test
        @DisplayName("Challenge: Invalid amount (<=0 or >10000) must NEVER consume rate limiter quota")
        void invalidAmountMustNotConsumeRateLimitQuota() {
            String account = "ACC-NO-LEAK";
            Instant now = Instant.now();
            when(mockRepository.existsById(any())).thenReturn(false);

            // Attempt 10 transactions with invalid amounts
            for (int i = 0; i < 5; i++) {
                TransactionCreatedEvent negEvent = buildEvent(UUID.randomUUID(), account, "-50.00", now);
                ValidationResult res = validationEngine.validate(negEvent);
                assertThat(res.isValid()).isFalse();
                assertThat(res.rejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());
            }

            for (int i = 0; i < 5; i++) {
                TransactionCreatedEvent highEvent = buildEvent(UUID.randomUUID(), account, "15000.00", now);
                ValidationResult res = validationEngine.validate(highEvent);
                assertThat(res.isValid()).isFalse();
                assertThat(res.rejectionReason()).isEqualTo(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription());
            }

            // Quota must still be completely untouched (0 used)
            assertThat(rateLimiter.getCurrentCount(account, now)).isEqualTo(0);

            // Now 5 valid transactions should all succeed
            for (int i = 0; i < 5; i++) {
                TransactionCreatedEvent validEvent = buildEvent(UUID.randomUUID(), account, "100.00", now);
                ValidationResult res = validationEngine.validate(validEvent);
                assertThat(res.isValid()).isTrue();
                assertThat(res.status()).isEqualTo(TransactionStatus.PROCESSED);
            }

            // 6th valid transaction now hits rate limit
            TransactionCreatedEvent floodEvent = buildEvent(UUID.randomUUID(), account, "100.00", now);
            ValidationResult floodRes = validationEngine.validate(floodEvent);
            assertThat(floodRes.isValid()).isFalse();
            assertThat(floodRes.rejectionReason()).isEqualTo(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription());
        }

        @Test
        @DisplayName("Challenge: Duplicate transaction check precedes all other checks and does not consume rate limiter")
        void duplicateCheckPrecedesAll() {
            UUID dupId = UUID.randomUUID();
            String account = "ACC-DUP-CHECK";
            Instant now = Instant.now();

            TransactionCreatedEvent dupEvent = buildEvent(dupId, account, "-50.00", now); // both duplicate AND negative amount
            when(mockRepository.existsById(dupId)).thenReturn(true);

            ValidationResult res = validationEngine.validate(dupEvent);

            assertThat(res.isValid()).isFalse();
            assertThat(res.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(res.rejectionReason()).isEqualTo(RejectionReason.DUPLICATE_TRANSACTION_ID.getDescription());
            assertThat(rateLimiter.getCurrentCount(account, now)).isEqualTo(0);
        }
    }

    // Helper thread-safe counter for concurrent tests
    private static class ConcurrentHashMapCounter {
        private final java.util.concurrent.ConcurrentHashMap<String, AtomicInteger> map = new java.util.concurrent.ConcurrentHashMap<>();

        public void increment(String key) {
            map.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
        }

        public int get(String key) {
            AtomicInteger val = map.get(key);
            return val != null ? val.get() : 0;
        }
    }
}
