package com.complex.tracer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

/**
 * Tests for {@code EvictionController} through the running server (RANDOM_PORT).
 *
 * <p>Covers the runtime eviction control endpoints:
 * {@code GET /eviction/status}, {@code POST /eviction/enable},
 * {@code POST /eviction/disable}.
 *
 * <p>Each test resets eviction to disabled in {@link #setUp()} so tests are
 * independent regardless of execution order.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EvictionControllerIntegrationTests {

    @LocalServerPort
    private int port;

    private final RestTemplate rest = new RestTemplate();

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> body(ResponseEntity<?> entity) {
        return (Map<String, Object>) entity.getBody();
    }

    @BeforeEach
    void setUp() {
        // ensure a clean (disabled) starting state for every test
        rest.postForEntity(url("/eviction/disable"), null, Map.class);
    }

    @Test
    void statusReturnsDisabledByDefault() {
        ResponseEntity<Map> res = rest.getForEntity(url("/eviction/status"), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        assertFalse((Boolean) body(res).get("evictionEnabled"));
    }

    @Test
    void enableThenStatusIsEnabled() {
        rest.postForEntity(url("/eviction/enable"), null, Map.class);

        ResponseEntity<Map> res = rest.getForEntity(url("/eviction/status"), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        assertTrue((Boolean) body(res).get("evictionEnabled"));
    }

    @Test
    void disableThenStatusIsDisabled() {
        rest.postForEntity(url("/eviction/enable"), null, Map.class);
        rest.postForEntity(url("/eviction/disable"), null, Map.class);

        ResponseEntity<Map> res = rest.getForEntity(url("/eviction/status"), Map.class);
        assertEquals(HttpStatus.OK, res.getStatusCode());
        assertFalse((Boolean) body(res).get("evictionEnabled"));
    }

    @Test
    void enableDisableResponseBodies() {
        ResponseEntity<Map> enableRes = rest.postForEntity(url("/eviction/enable"), null, Map.class);
        assertEquals(HttpStatus.OK, enableRes.getStatusCode());
        assertEquals("enabled", body(enableRes).get("eviction"));

        ResponseEntity<Map> disableRes = rest.postForEntity(url("/eviction/disable"), null, Map.class);
        assertEquals(HttpStatus.OK, disableRes.getStatusCode());
        assertEquals("disabled", body(disableRes).get("eviction"));
    }
}
