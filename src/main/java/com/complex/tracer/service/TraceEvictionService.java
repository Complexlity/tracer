package com.complex.tracer.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.complex.tracer.repository.TraceRepository;

@Service
public class TraceEvictionService {

    private static final int EVICT_BATCH_SIZE = 1_000;
    private static final int EVICT_WINDOW_MINITES = 30;
    private static final int FIXED_DELAY = 30;
    

    private static final long EVICTION_WINDOW_NANOS = Duration.ofMinutes(EVICT_WINDOW_MINITES).toNanos();

    private final TraceRepository traceRepository;

    public TraceEvictionService(TraceRepository traceRepository) {
        this.traceRepository = traceRepository;
    }

    @Scheduled(fixedDelay = FIXED_DELAY)
    @Transactional
    public void evict() {
        Instant now = Instant.now();
        long cutoffNanos = now.getEpochSecond() * 1_000_000_000L + now.getNano() - EVICTION_WINDOW_NANOS;

        // lock in a stable order and skip rows ingest is holding
        List<UUID> ids = traceRepository.findExpiredTraceIds(cutoffNanos, EVICT_BATCH_SIZE);
        if (ids.isEmpty()) {
            return;
        }

        
        traceRepository.deleteTraces(ids);
    }
}
