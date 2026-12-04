package com.complex.tracer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.time.Instant;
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
import com.complex.tracer.service.TraceEvictionService;

@SpringBootTest
class TraceEvictionIntegrationTests {

    @Autowired
    private TraceEvictionService evictionService;

    @Autowired
    private SpanRepository spanRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private static long nowNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    @Test
    @Transactional
    void evictRemovesExpiredTracesAndCascadesToSpans() {
        // Derive the cutoff from the service so the test stays correct even if the
        // eviction window changes. A trace older than the cutoff is evicted, a trace
        // newer than the cutoff is kept. The 1 minute margin absorbs any clock skew
        // between this test's now() and the service's now().
        long windowNanos = evictionService.getEvictionWindowNanos();
        long cutoff = nowNanos() - windowNanos;
        long margin = Duration.ofMinutes(1).toNanos();
        long expiredStart = cutoff - margin;
        long freshStart = cutoff + margin;

        UUID oldTraceId = UUID.randomUUID();
        UUID freshTraceId = UUID.randomUUID();

        spanRepository.ingestSpans(List.of(
                new SpanModel(oldTraceId, UUID.randomUUID(), null, "svc", "op", expiredStart, expiredStart + 10, "ok", Map.of()),
                new SpanModel(freshTraceId, UUID.randomUUID(), null, "svc", "op", freshStart, freshStart + 10, "ok",
                        Map.of())));

        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, oldTraceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, freshTraceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, oldTraceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, freshTraceId));

        evictionService.setEvictionEnabled(true);
        evictionService.evict();

        assertEquals(0, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, oldTraceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, freshTraceId));
        assertEquals(0, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, oldTraceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, freshTraceId));
    }

    @Test
    @Transactional
    void evictNoOpsWhenNothingExpired() {
        long windowNanos = evictionService.getEvictionWindowNanos();
        long cutoff = nowNanos() - windowNanos;
        // Newer than the cutoff -> nothing should be evicted.
        long freshStart = cutoff + Duration.ofMinutes(1).toNanos();

        UUID traceId = UUID.randomUUID();
        spanRepository.ingestSpans(List.of(
                new SpanModel(traceId, UUID.randomUUID(), null, "svc", "op", freshStart, freshStart + 10, "ok",
                        Map.of())));

        evictionService.evict();

        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, traceId));
    }
}
