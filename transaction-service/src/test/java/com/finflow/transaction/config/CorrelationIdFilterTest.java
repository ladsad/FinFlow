package com.finflow.transaction.config;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CorrelationIdFilterTest {

    @Mock
    private Tracer tracer;

    private CorrelationIdFilter filter;

    @BeforeEach
    void setUp() {
        filter = new CorrelationIdFilter(tracer);
        MDC.clear();
    }

    @Test
    @DisplayName("Should use incoming X-Correlation-ID header if provided")
    void shouldUseIncomingCorrelationId() throws ServletException, IOException {
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String expectedCorrId = "custom-corr-id-12345";
        request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, expectedCorrId);

        AtomicReference<String> mdcValueInsideFilter = new AtomicReference<>();
        FilterChain chain = (req, res) -> {
            mdcValueInsideFilter.set(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY));
        };

        filter.doFilter(request, response, chain);

        assertThat(response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER)).isEqualTo(expectedCorrId);
        assertThat(mdcValueInsideFilter.get()).isEqualTo(expectedCorrId);
        assertThat(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("Should generate a new UUID correlation ID if header is omitted or blank")
    void shouldGenerateCorrelationIdWhenMissing() throws ServletException, IOException {
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();

        AtomicReference<String> mdcValueInsideFilter = new AtomicReference<>();
        FilterChain chain = (req, res) -> {
            mdcValueInsideFilter.set(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY));
        };

        filter.doFilter(request, response, chain);

        String generatedHeader = response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER);
        assertThat(generatedHeader).isNotNull();
        assertThat(UUID.fromString(generatedHeader)).isNotNull();
        assertThat(mdcValueInsideFilter.get()).isEqualTo(generatedHeader);
        assertThat(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("Should inject baggage into tracer when active span exists")
    void shouldInjectBaggageWhenSpanActive() throws ServletException, IOException {
        Span activeSpan = mock(Span.class);
        when(tracer.currentSpan()).thenReturn(activeSpan);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, "test-baggage-id");

        FilterChain chain = (req, res) -> {};

        filter.doFilter(request, response, chain);

        verify(tracer).createBaggageInScope(eq(CorrelationIdFilter.CORRELATION_ID_MDC_KEY), eq("test-baggage-id"));
    }

    @Test
    @DisplayName("Should work properly when Tracer is null")
    void shouldWorkWhenTracerIsNull() throws ServletException, IOException {
        CorrelationIdFilter nullTracerFilter = new CorrelationIdFilter(null);
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, "no-tracer-id");

        nullTracerFilter.doFilter(request, response, (req, res) -> {});

        assertThat(response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER)).isEqualTo("no-tracer-id");
    }
}
