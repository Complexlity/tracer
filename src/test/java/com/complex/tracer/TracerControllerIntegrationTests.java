package com.complex.tracer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestTemplate;

/**
 * Tests for {@code TracerController} through the running server (RANDOM_PORT).
 *
 * <p>Covers the span ingestion endpoint ({@code POST /spans}), the span listing
 * endpoint ({@code GET /spans}), and the health endpoint ({@code GET /health}).
 *
 * <p>The server is started with a 1-second eviction window
 * ({@code eviction.window.seconds=1}) so that the freshness filter is testable
 * without waiting: spans older than 1 second are dropped by the controller,
 * spans younger than 1 second are kept.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "eviction.window.seconds=1")
class TracerControllerIntegrationTests {

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final RestTemplate rest = new RestTemplate();

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    @BeforeEach
    void clearTables() {
        // keep tests isolated on the shared (docker) database
        jdbcTemplate.update("DELETE FROM spans");
        jdbcTemplate.update("DELETE FROM traces");
    }

    private static long nowNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> body(ResponseEntity<?> entity) {
        return (Map<String, Object>) entity.getBody();
    }

    private static Map<String, Object> span(String traceId, String spanId, String parentSpanId,
            String service, String operation, long startTime, long endTime, String status) {
        Map<String, Object> s = new HashMap<>();
        s.put("trace_id", traceId);
        s.put("span_id", spanId);
        s.put("parent_span_id", parentSpanId);
        s.put("service", service);
        s.put("operation", operation);
        s.put("start_time", startTime);
        s.put("end_time", endTime);
        s.put("status", status);
        s.put("tags", Map.of());
        return s;
    }

    @Test
    void healthReturnsOk() {
        ResponseEntity<String> res = rest.getForEntity(url("/health"), String.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        assertEquals("All good", res.getBody());
    }

    @Test
    void postSpansIngestsSpansAndGetSpansListsThem() {
        long now = nowNanos();
        UUID traceId = UUID.randomUUID();
        UUID rootSpanId = UUID.randomUUID();

        Map<String, Object> request = Map.of("spans", List.of(
                span(traceId.toString(), rootSpanId.toString(), null, "checkout", "place_order",
                        now, now + 30_000_000_000L, "ok"),
                span(traceId.toString(), UUID.randomUUID().toString(), rootSpanId.toString(),
                        "payments", "charge", now + 10_000_000_000L, now + 15_000_000_000L,
                        "error")));

        ResponseEntity<String> postRes = rest.postForEntity(url("/spans"), request, String.class);
        assertEquals(HttpStatus.OK, postRes.getStatusCode());

        ResponseEntity<Map> getRes = rest.getForEntity(url("/spans"), Map.class);
        assertEquals(HttpStatus.OK, getRes.getStatusCode());
        assertEquals(2, body(getRes).get("length"));

        // spans are persisted in the database
        assertEquals(2, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, traceId));
    }

    @Test
    void postSpansThenGetTraceReturnsTreeOrderedSpans() {
        long now = nowNanos();
        UUID traceId = UUID.randomUUID();
        UUID root = UUID.randomUUID();
        UUID child1 = UUID.randomUUID();
        UUID child2 = UUID.randomUUID();

        Map<String, Object> request = Map.of("spans", List.of(
                // children sent before the root to exercise tree reordering
                span(traceId.toString(), child2.toString(), root.toString(), "payment", "capture",
                        now + 20_000_000_000L, now + 25_000_000_000L, "ok"),
                span(traceId.toString(), child1.toString(), root.toString(), "inventory", "reserve_stock",
                        now + 10_000_000_000L, now + 15_000_000_000L, "ok"),
                span(traceId.toString(), root.toString(), null, "checkout", "place_order",
                        now, now + 30_000_000_000L, "ok")));

        rest.postForEntity(url("/spans"), request, String.class);

        ResponseEntity<Map> res = rest.getForEntity(url("/traces/" + traceId), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> spans = (List<Map<String, Object>>) body(res).get("spans");
        assertThat(spans).hasSize(3);

        // root at the top level, then children in pre-order by start time
        assertEquals(root.toString(), spans.get(0).get("span_id"));
        assertThat(spans.get(0).get("parent_span_id")).isNull();
        assertEquals(child1.toString(), spans.get(1).get("span_id"));
        assertEquals(root.toString(), spans.get(1).get("parent_span_id"));
        assertEquals(child2.toString(), spans.get(2).get("span_id"));
        assertEquals(root.toString(), spans.get(2).get("parent_span_id"));
    }

    @Test
    void postSpansOutsideTheEvictionWindowAreFilteredOut() {
        // Window is 1 second; a span from 40 seconds ago is well outside it.
        long now = nowNanos();
        long fortySecondsAgo = now - Duration.ofSeconds(40).toNanos();
        UUID traceId = UUID.randomUUID();

        Map<String, Object> request = Map.of("spans", List.of(
                span(traceId.toString(), UUID.randomUUID().toString(), null, "checkout", "place_order",
                        fortySecondsAgo, fortySecondsAgo + 10_000_000_000L, "ok")));

        ResponseEntity<String> postRes = rest.postForEntity(url("/spans"), request, String.class);
        assertEquals(HttpStatus.OK, postRes.getStatusCode());

        // the stale span was filtered by the controller, nothing persisted
        assertEquals(0, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, traceId));
        assertEquals(0, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, traceId));
    }

    @Test
    void postSpansInsideTheEvictionWindowAreKept() {
        // Window is 1 second; a span with startTime = now is inside it.
        long now = nowNanos();
        UUID traceId = UUID.randomUUID();

        Map<String, Object> request = Map.of("spans", List.of(
                span(traceId.toString(), UUID.randomUUID().toString(), null, "checkout", "place_order",
                        now, now + 10_000_000_000L, "ok")));

        ResponseEntity<String> postRes = rest.postForEntity(url("/spans"), request, String.class);
        assertEquals(HttpStatus.OK, postRes.getStatusCode());

        // the fresh span was kept and persisted
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", Integer.class, traceId));
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM traces WHERE trace_id = ?", Integer.class, traceId));
    }

    @Test
    void getSpansReturnsEmptyWhenNoSpansIngested() {
        ResponseEntity<Map> res = rest.getForEntity(url("/spans"), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        assertEquals(0, body(res).get("length"));
    }
}
