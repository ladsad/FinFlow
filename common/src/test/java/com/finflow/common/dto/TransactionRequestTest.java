package com.finflow.common.dto;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionRequestTest {

    private static Validator validator;

    @BeforeAll
    static void setUp() {
        ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @Test
    @DisplayName("Should construct with getters and setters")
    void testGettersAndSetters() {
        TransactionRequest req = new TransactionRequest();
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();

        req.setId(id);
        req.setAccountId("ACC-123");
        req.setAmount(BigDecimal.valueOf(100.50));
        req.setCurrency("USD");
        req.setType(TransactionType.DEBIT);
        req.setTimestamp(now);
        req.setStatus(TransactionStatus.PENDING);

        assertThat(req.getId()).isEqualTo(id);
        assertThat(req.getAccountId()).isEqualTo("ACC-123");
        assertThat(req.getAmount()).isEqualTo(BigDecimal.valueOf(100.50));
        assertThat(req.getCurrency()).isEqualTo("USD");
        assertThat(req.getType()).isEqualTo(TransactionType.DEBIT);
        assertThat(req.getTimestamp()).isEqualTo(now);
        assertThat(req.getStatus()).isEqualTo(TransactionStatus.PENDING);
    }

    @Test
    @DisplayName("Should build via Builder pattern")
    void testBuilder() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();

        TransactionRequest req = TransactionRequest.builder()
                .id(id)
                .accountId("ACC-456")
                .amount(BigDecimal.valueOf(250.00))
                .currency("EUR")
                .type(TransactionType.CREDIT)
                .timestamp(now)
                .status(TransactionStatus.PENDING)
                .build();

        assertThat(req.getId()).isEqualTo(id);
        assertThat(req.getAccountId()).isEqualTo("ACC-456");
        assertThat(req.getAmount()).isEqualTo(BigDecimal.valueOf(250.00));
        assertThat(req.getCurrency()).isEqualTo("EUR");
        assertThat(req.getType()).isEqualTo(TransactionType.CREDIT);
        assertThat(req.getTimestamp()).isEqualTo(now);
        assertThat(req.getStatus()).isEqualTo(TransactionStatus.PENDING);
    }

    @Test
    @DisplayName("Should validate valid TransactionRequest without violations")
    void testValidBeanValidation() {
        TransactionRequest req = TransactionRequest.builder()
                .id(UUID.randomUUID())
                .accountId("ACC-789")
                .amount(BigDecimal.valueOf(50.00))
                .currency("GBP")
                .type(TransactionType.DEBIT)
                .timestamp(Instant.now())
                .status(TransactionStatus.PENDING)
                .build();

        Set<ConstraintViolation<TransactionRequest>> violations = validator.validate(req);
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should flag constraint violations on invalid inputs")
    void testInvalidBeanValidation() {
        TransactionRequest req = new TransactionRequest();
        req.setCurrency("invalid-code");

        Set<ConstraintViolation<TransactionRequest>> violations = validator.validate(req);
        assertThat(violations).isNotEmpty();
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("id"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("accountId"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("amount"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("currency"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("type"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("timestamp"));
        assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("status"));
    }

    @Test
    @DisplayName("Should verify full equals and hashCode branch coverage")
    void testEqualsAndHashCode() {
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        Instant now = Instant.now();

        TransactionRequest req1 = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest req2 = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffId = new TransactionRequest(id2, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffAcc = new TransactionRequest(id1, "ACC-2", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffAmt = new TransactionRequest(id1, "ACC-1", BigDecimal.ONE, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffCur = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "EUR", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffType = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.CREDIT, now, TransactionStatus.PENDING);
        TransactionRequest reqDiffTime = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now.plusSeconds(60), TransactionStatus.PENDING);
        TransactionRequest reqDiffStat = new TransactionRequest(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PROCESSED);

        assertThat(req1.equals(req1)).isTrue();
        assertThat(req1.equals(null)).isFalse();
        assertThat(req1.equals("different-class")).isFalse();
        assertThat(req1).isEqualTo(req2);
        assertThat(req1.hashCode()).isEqualTo(req2.hashCode());

        assertThat(req1).isNotEqualTo(reqDiffId);
        assertThat(req1).isNotEqualTo(reqDiffAcc);
        assertThat(req1).isNotEqualTo(reqDiffAmt);
        assertThat(req1).isNotEqualTo(reqDiffCur);
        assertThat(req1).isNotEqualTo(reqDiffType);
        assertThat(req1).isNotEqualTo(reqDiffTime);
        assertThat(req1).isNotEqualTo(reqDiffStat);

        assertThat(req1.toString()).contains("ACC-1").contains("USD");
    }
}
