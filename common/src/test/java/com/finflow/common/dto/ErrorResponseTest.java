package com.finflow.common.dto;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ErrorResponseTest {

    @Test
    @DisplayName("Should build ErrorResponse and ValidationError with accessors")
    void testAccessorsAndBuilder() {
        Instant now = Instant.now();
        ErrorResponse.ValidationError error = new ErrorResponse.ValidationError("amount", "-5.00", "Amount must be positive");

        assertThat(error.field()).isEqualTo("amount");
        assertThat(error.rejectedValue()).isEqualTo("-5.00");
        assertThat(error.message()).isEqualTo("Amount must be positive");

        ErrorResponse response = ErrorResponse.builder()
                .type("about:blank")
                .title("Bad Request")
                .status(400)
                .detail("Validation failed")
                .instance("/transactions")
                .timestamp(now)
                .addError("amount", "-5.00", "Amount must be positive")
                .build();

        assertThat(response.getType()).isEqualTo("about:blank");
        assertThat(response.getTitle()).isEqualTo("Bad Request");
        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getDetail()).isEqualTo("Validation failed");
        assertThat(response.getInstance()).isEqualTo("/transactions");
        assertThat(response.getTimestamp()).isEqualTo(now);
        assertThat(response.getErrors()).hasSize(1);
        assertThat(response.getErrors().get(0).field()).isEqualTo("amount");
    }

    @Test
    @DisplayName("Should verify factory helper methods")
    void testFactoryMethods() {
        ErrorResponse badReq = ErrorResponse.badRequest(
                "Invalid payload", "/transactions",
                List.of(new ErrorResponse.ValidationError("currency", "US", "Must be 3 letters"))
        );
        assertThat(badReq.getStatus()).isEqualTo(400);
        assertThat(badReq.getTitle()).isEqualTo("Bad Request");
        assertThat(badReq.getErrors()).hasSize(1);

        ErrorResponse conflict = ErrorResponse.conflict("Duplicate ID", "/transactions");
        assertThat(conflict.getStatus()).isEqualTo(409);
        assertThat(conflict.getTitle()).isEqualTo("Conflict");

        ErrorResponse notFound = ErrorResponse.notFound("Tx not found", "/transactions/123");
        assertThat(notFound.getStatus()).isEqualTo(404);
        assertThat(notFound.getTitle()).isEqualTo("Not Found");
    }

    @Test
    @DisplayName("Should enforce null checks on ValidationError record")
    void testValidationErrorNulls() {
        assertThatThrownBy(() -> new ErrorResponse.ValidationError(null, "val", "msg"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ErrorResponse.ValidationError("field", "val", null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should verify equals, hashCode, and toString contracts")
    void testEqualsHashCodeToString() {
        Instant now = Instant.now();
        ErrorResponse e1 = new ErrorResponse("about:blank", "Bad Request", 400, "detail", "/tx", now, null);
        ErrorResponse e2 = new ErrorResponse("about:blank", "Bad Request", 400, "detail", "/tx", now, null);
        ErrorResponse diff = ErrorResponse.notFound("not found", "/tx");

        assertThat(e1.equals(e1)).isTrue();
        assertThat(e1.equals(null)).isFalse();
        assertThat(e1.equals("other")).isFalse();
        assertThat(e1).isEqualTo(e2);
        assertThat(e1.hashCode()).isEqualTo(e2.hashCode());
        assertThat(e1).isNotEqualTo(diff);
        assertThat(e1.toString()).contains("400").contains("Bad Request");
    }
}
