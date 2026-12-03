package com.complex.tracer.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.complex.tracer.repository.TraceRepository;

@Service
public class TraceEvictionService {

    private static final Logger log = LoggerFactory.getLogger(TraceEvictionService.class);

    private static final int EVICT_BATCH_SIZE = 1_000;
    private static final int FIXED_DELAY_MS = 1_000;

    private final long evictionWindowNanos;

    private volatile boolean evictionEnabled = false;

    private static final String SELECT_SPANS_FOR_TRACE_SQL = """
            SELECT span_id, parent_span_id, service, operation, start_time, end_time, status, tags
            FROM spans
            WHERE trace_id = ?
            """;

    private final TraceRepository traceRepository;
    private final JdbcTemplate jdbcTemplate;

    public TraceEvictionService(TraceRepository traceRepository, JdbcTemplate jdbcTemplate,
            @Value("${eviction.window.seconds:0}") int evictionWindowSeconds,
            @Value("${eviction.window.minutes:1}") int evictionWindowMinutes) {
        this.traceRepository = traceRepository;
        this.jdbcTemplate = jdbcTemplate;
        // seconds takes precedence when set; otherwise fall back to minutes
        long windowNanos;
        if (evictionWindowSeconds > 0) {
            windowNanos = Duration.ofSeconds(evictionWindowSeconds).toNanos();
        } else {
            windowNanos = Duration.ofMinutes(evictionWindowMinutes).toNanos();
        }
        this.evictionWindowNanos = windowNanos;
    }

    public long getEvictionWindowNanos() {
        return evictionWindowNanos;
    }

    public boolean isEvictionEnabled() {
        return evictionEnabled;
    }

    public void setEvictionEnabled(boolean enabled) {
        this.evictionEnabled = enabled;
        log.info("Eviction {}", enabled ? "enabled" : "disabled");
    }

    @Scheduled(fixedDelay = FIXED_DELAY_MS)
    @Transactional
    public void evict() {
        if (!evictionEnabled) {
            return;
        }
        System.out.println("I'm running evict now");
        Instant now = Instant.now();
        long cutoffNanos = now.getEpochSecond() * 1_000_000_000L + now.getNano() - evictionWindowNanos;

        // lock in a stable order and skip rows ingest is holding
        List<UUID> ids = traceRepository.findExpiredTraceIds(cutoffNanos, EVICT_BATCH_SIZE);
        if (ids.isEmpty()) {
            return;
        }

        // log what is being evicted before the cascading delete removes it
        //TEMP: used for developement
        for (UUID id : ids) {
            List<Map<String, Object>> spans = jdbcTemplate.queryForList(SELECT_SPANS_FOR_TRACE_SQL, id);
            System.out.printf("Evicting trace %s with %d spans: %s%n", id, spans.size(), spans);
            log.info("Evicting trace {} with {} spans: {}", id, spans.size(), spans);
        }

        // cascades to spans via ON DELETE CASCADE
        traceRepository.deleteTraces(ids);
    }
}
