package com.finflow.common.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class ErrorResponse {

    @JsonProperty("type")
    private String type;

    @JsonProperty("title")
    private String title;

    @JsonProperty("status")
    private int status;

    @JsonProperty("detail")
    private String detail;

    @JsonProperty("instance")
    private String instance;

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    @JsonProperty("errors")
    private List<ValidationError> errors;

    public ErrorResponse() {
        this.timestamp = Instant.now();
        this.errors = new ArrayList<>();
    }

    public ErrorResponse(String type, String title, int status, String detail, String instance,
                         Instant timestamp, List<ValidationError> errors) {
        this.type = type;
        this.title = title;
        this.status = status;
        this.detail = detail;
        this.instance = instance;
        this.timestamp = timestamp != null ? timestamp : Instant.now();
        this.errors = errors != null ? new ArrayList<>(errors) : new ArrayList<>();
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public int getStatus() {
        return status;
    }

    public void setStatus(int status) {
        this.status = status;
    }

    public String getDetail() {
        return detail;
    }

    public void setDetail(String detail) {
        this.detail = detail;
    }

    public String getInstance() {
        return instance;
    }

    public void setInstance(String instance) {
        this.instance = instance;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public List<ValidationError> getErrors() {
        return errors != null ? Collections.unmodifiableList(errors) : Collections.emptyList();
    }

    public void setErrors(List<ValidationError> errors) {
        this.errors = errors != null ? new ArrayList<>(errors) : new ArrayList<>();
    }

    public void addError(String field, Object rejectedValue, String message) {
        if (this.errors == null) {
            this.errors = new ArrayList<>();
        }
        this.errors.add(new ValidationError(field, rejectedValue, message));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String type = "about:blank";
        private String title;
        private int status;
        private String detail;
        private String instance;
        private Instant timestamp = Instant.now();
        private List<ValidationError> errors = new ArrayList<>();

        public Builder type(String type) {
            this.type = type;
            return this;
        }

        public Builder title(String title) {
            this.title = title;
            return this;
        }

        public Builder status(int status) {
            this.status = status;
            return this;
        }

        public Builder detail(String detail) {
            this.detail = detail;
            return this;
        }

        public Builder instance(String instance) {
            this.instance = instance;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder errors(List<ValidationError> errors) {
            this.errors = errors != null ? new ArrayList<>(errors) : new ArrayList<>();
            return this;
        }

        public Builder addError(String field, Object rejectedValue, String message) {
            this.errors.add(new ValidationError(field, rejectedValue, message));
            return this;
        }

        public ErrorResponse build() {
            return new ErrorResponse(type, title, status, detail, instance, timestamp, errors);
        }
    }

    public static ErrorResponse of(int status, String title, String detail, String instance) {
        return builder()
                .status(status)
                .title(title)
                .detail(detail)
                .instance(instance)
                .build();
    }

    public static ErrorResponse badRequest(String detail, String instance, List<ValidationError> validationErrors) {
        return builder()
                .status(400)
                .title("Bad Request")
                .detail(detail)
                .instance(instance)
                .errors(validationErrors)
                .build();
    }

    public static ErrorResponse conflict(String detail, String instance) {
        return of(409, "Conflict", detail, instance);
    }

    public static ErrorResponse notFound(String detail, String instance) {
        return of(404, "Not Found", detail, instance);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ErrorResponse that = (ErrorResponse) o;
        return status == that.status &&
                Objects.equals(type, that.type) &&
                Objects.equals(title, that.title) &&
                Objects.equals(detail, that.detail) &&
                Objects.equals(instance, that.instance) &&
                Objects.equals(timestamp, that.timestamp) &&
                Objects.equals(errors, that.errors);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, title, status, detail, instance, timestamp, errors);
    }

    @Override
    public String toString() {
        return "ErrorResponse{" +
                "type='" + type + '\'' +
                ", title='" + title + '\'' +
                ", status=" + status +
                ", detail='" + detail + '\'' +
                ", instance='" + instance + '\'' +
                ", timestamp=" + timestamp +
                ", errors=" + errors +
                '}';
    }

    /**
     * Inner record representing a single field-level validation violation.
     */
    public record ValidationError(
        @JsonProperty("field") String field,
        @JsonProperty("rejectedValue") Object rejectedValue,
        @JsonProperty("message") String message
    ) {
        public ValidationError {
            Objects.requireNonNull(field, "field must not be null");
            Objects.requireNonNull(message, "message must not be null");
        }
    }
}
