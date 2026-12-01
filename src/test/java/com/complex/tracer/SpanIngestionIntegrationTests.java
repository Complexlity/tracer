package com.complex.tracer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import com.complex.tracer.models.SpanModel;
import com.complex.tracer.repository.SpanRepository;

@SpringBootTest
class SpanIngestionIntegrationTests {

    @Autowired
    private SpanRepository spanRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @Transactional
    void insertsSpansAndUpdatesTraceSummaryOnlyOnceForDuplicateBatch() {
        UUID traceId = UUID.randomUUID();
        UUID rootSpanId = UUID.randomUUID();
        List<SpanModel> spans = List.of(
                new SpanModel(
                        traceId,
                        rootSpanId,
                        null,
                        "checkout",
                        "request",
                        100L,
                        180L,
                        "ok",
                        Map.of("tier", "api")),
                new SpanModel(
                        traceId,
                        UUID.randomUUID(),
                        rootSpanId,
                        "payments",
                        "charge",
                        90L,
                        200L,
                        "error",
                        Map.of()));

        spanRepository.ingestSpans(spans);
        spanRepository.ingestSpans(spans);

        assertEquals(2, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?",
                Integer.class,
                traceId));
        assertEquals(2, jdbcTemplate.queryForObject(
                "SELECT span_count FROM traces WHERE trace_id = ?",
                Integer.class,
                traceId));
        assertTrue(jdbcTemplate.queryForObject(
                "SELECT has_error FROM traces WHERE trace_id = ?",
                Boolean.class,
                traceId));
        assertEquals("checkout", jdbcTemplate.queryForObject(
                "SELECT root_service FROM traces WHERE trace_id = ?",
                String.class,
                traceId));
        assertEquals(90L, jdbcTemplate.queryForObject(
                "SELECT start_time FROM traces WHERE trace_id = ?",
                Long.class,
                traceId));
        assertEquals(200L, jdbcTemplate.queryForObject(
                "SELECT end_time FROM traces WHERE trace_id = ?",
                Long.class,
                traceId));
    }
}
