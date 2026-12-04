package com.complex.tracer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TracesControllerIntegrationTests {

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

    private void insertTrace(UUID traceId, long startTime, long endTime, String rootService,
            String rootOperation, int spanCount, boolean hasError) {
        jdbcTemplate.update(
                """
                        INSERT INTO traces (trace_id, start_time, end_time, root_service, root_operation,
                            span_count, has_error)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""",
                traceId, startTime, endTime, rootService, rootOperation, spanCount, hasError);
    }

    private void insertSpan(UUID traceId, UUID spanId, UUID parentSpanId, String service, String operation,
            long startTime, long endTime, String status) {
        jdbcTemplate.update(
                """
                        INSERT INTO spans (trace_id, span_id, parent_span_id, service, operation,
                            start_time, end_time, status, tags)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, '{}')""",
                traceId, spanId, parentSpanId, service, operation, startTime, endTime, status);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> body(ResponseEntity<?> entity) {
        return (Map<String, Object>) entity.getBody();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> traces(Map<String, Object> body) {
        return (List<Map<String, Object>>) body.get("traces");
    }

    @Test
    void listTracesReturnsPageAndTotalBeforePagination() {
        long now = nowNanos();
        long tenSeconds = 10_000_000_000L;

        UUID fresh1 = UUID.randomUUID();
        UUID fresh2 = UUID.randomUUID();
        insertTrace(fresh1, now, now + 30_000_000_000L, "checkout", "place_order", 3, false);
        insertTrace(fresh2, now - tenSeconds, now + 5_000_000_000L, "inventory", "reserve_stock", 2, true);
        // older than the rolling window -> excluded from both the page and the total
        insertTrace(UUID.randomUUID(), now - Duration.ofMinutes(2).toNanos(),
                now - Duration.ofMinutes(2).toNanos() + 1_000_000_000L, "old", "op", 1, false);

        // first page, no limit
        ResponseEntity<Map> page = rest.getForEntity(url("/traces?limit=10"), Map.class);
        assertEquals(HttpStatus.OK, page.getStatusCode());
        assertThat(page.getHeaders().getFirst("X-Trace-Cutoff-Nanos")).isNotBlank();
        Map<String, Object> pageBody = body(page);
        assertEquals(2, pageBody.get("total"));
        assertThat(traces(pageBody)).hasSize(2);
        // newest first
        assertEquals(fresh1.toString(), traces(pageBody).get(0).get("trace_id"));
        assertEquals(fresh2.toString(), traces(pageBody).get(1).get("trace_id"));
        Map<String, Object> summary = traces(pageBody).get(0);
        assertEquals("checkout", summary.get("root_service"));
        assertEquals("place_order", summary.get("root_operation"));
        assertEquals(3, summary.get("span_count"));
        assertEquals(30000, summary.get("duration_ms"));
        assertEquals("ok", summary.get("status"));

        // pagination shrinks the page but not the total
        ResponseEntity<Map> first = rest.getForEntity(url("/traces?limit=1&offset=0"), Map.class);
        assertEquals(HttpStatus.OK, first.getStatusCode());
        Map<String, Object> firstBody = body(first);
        assertEquals(2, firstBody.get("total"));
        assertThat(traces(firstBody)).hasSize(1);

        ResponseEntity<Map> second = rest.getForEntity(url("/traces?limit=1&offset=1"), Map.class);
        assertEquals(HttpStatus.OK, second.getStatusCode());
        Map<String, Object> secondBody = body(second);
        assertEquals(2, secondBody.get("total"));
        assertEquals(fresh2.toString(), traces(secondBody).get(0).get("trace_id"));
    }

    @Test
    void getTraceReturnsSpansWithTreeOrderAnd404WhenMissing() {
        long now = nowNanos();
        UUID traceId = UUID.randomUUID();
        UUID root = UUID.randomUUID();
        UUID child1 = UUID.randomUUID();
        UUID child2 = UUID.randomUUID();

        insertTrace(traceId, now, now + 30_000_000_000L, "checkout", "place_order", 3, false);
        // spans inserted out of order: children before the root
        insertSpan(traceId, child2, root, "payment", "capture", now + 20_000_000_000L,
                now + 25_000_000_000L, "ok");
        insertSpan(traceId, child1, root, "inventory", "reserve_stock", now + 10_000_000_000L,
                now + 15_000_000_000L, "ok");
        insertSpan(traceId, root, null, "checkout", "place_order", now, now + 30_000_000_000L, "ok");

        ResponseEntity<Map> res = rest.getForEntity(url("/traces/" + traceId), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> spans = (List<Map<String, Object>>) body(res).get("spans");
        assertThat(spans).hasSize(3);

        // root at the top level, then children in pre-order by start time
        assertEquals(root.toString(), spans.get(0).get("span_id"));
        assertThat(spans.get(0).get("parent_span_id")).isNull();
        assertEquals(traceId.toString(), spans.get(0).get("trace_id"));
        assertEquals("checkout", spans.get(0).get("service"));
        assertEquals("place_order", spans.get(0).get("operation"));
        assertEquals(now, spans.get(0).get("start_time"));
        assertEquals(Map.of(), spans.get(0).get("tags"));

        assertEquals(child1.toString(), spans.get(1).get("span_id"));
        assertEquals(root.toString(), spans.get(1).get("parent_span_id"));
        assertEquals("inventory", spans.get(1).get("service"));

        assertEquals(child2.toString(), spans.get(2).get("span_id"));
        assertEquals(root.toString(), spans.get(2).get("parent_span_id"));
        assertEquals("payment", spans.get(2).get("service"));

        HttpClientErrorException ex = assertThrows(HttpClientErrorException.class,
                () -> rest.getForEntity(url("/traces/" + UUID.randomUUID()), Map.class));
        assertEquals(HttpStatus.NOT_FOUND, ex.getStatusCode());
    }

    @Test
    void getAllTracesReturnsTracesOutsideTheRollingWindow() {
        long now = nowNanos();

        // inside the rolling window
        UUID fresh = UUID.randomUUID();
        insertTrace(fresh, now, now + 30_000_000_000L, "checkout", "place_order", 3, false);
        // older than the rolling window -> excluded from /traces but included in /traces/all
        UUID old = UUID.randomUUID();
        insertTrace(old, now - Duration.ofMinutes(2).toNanos(),
                now - Duration.ofMinutes(2).toNanos() + 1_000_000_000L, "old", "op", 1, false);

        ResponseEntity<Map> res = rest.getForEntity(url("/traces/all?limit=10"), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        Map<String, Object> resBody = body(res);
        assertEquals(2, resBody.get("total"));
        assertThat(traces(resBody)).hasSize(2);
    }
}
