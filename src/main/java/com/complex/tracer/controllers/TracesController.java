package com.complex.tracer.controllers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.complex.tracer.models.SpanModel;
import com.complex.tracer.models.TraceModel;
import com.complex.tracer.repository.SpanRepository;
import com.complex.tracer.repository.TraceRepository;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Read-only trace endpoints used by the dashboard and the verifier.
 *
 * <p>Contract:
 * <ul>
 *   <li>{@code GET /traces?limit=&offset=} returns {@code { traces: [...], total }},
 *       where {@code total} is the number of traces in the rolling window before
 *       pagination and {@code traces} is the current page. The response header
 *       {@code X-Trace-Cutoff-Nanos} contains the exact rolling-window cutoff.</li>
 *   <li>{@code GET /traces/{traceId}} returns the full span list for a trace,
 *       or 404 when no trace with that id exists.</li>
 * </ul>
 */
@RequestMapping("/traces")
@RestController
public class TracesController {

    private static final String DEFAULT_LIMIT = "1000";

    private final TraceRepository traceRepository;
    private final SpanRepository spanRepository;


    
    @Value("${eviction.window.seconds:60}")
    private int windowSeconds;

    public TracesController(TraceRepository traceRepository, SpanRepository spanRepository) {
        this.traceRepository = traceRepository;
        this.spanRepository = spanRepository;
    }

    /**
     * List traces inside the rolling window.
     *
     * @param limit  max number of traces to return (default 1000)
     * @param offset number of traces to skip (default 0)
     */
    @GetMapping
    public ResponseEntity<TracesResponse> listTraces(
            @RequestParam(defaultValue = DEFAULT_LIMIT) int limit,
            @RequestParam(defaultValue = "0") int offset) {
        Instant now = Instant.now();
        long cutoffNanos = now.getEpochSecond() * 1_000_000_000L + now.getNano()
                - Duration.ofSeconds(windowSeconds).toNanos();

        // rows: the current page, total: count before pagination
        List<TraceModel> rows = traceRepository.findTracesInWindow(cutoffNanos, limit, offset);
        int total = traceRepository.countTracesInWindow(cutoffNanos);

        List<TraceSummary> traces = rows.stream()
                .map(this::toSummary)
                .toList();
        return ResponseEntity.ok()
                .header("X-Trace-Cutoff-Nanos", Long.toString(cutoffNanos))
                .body(new TracesResponse(traces, total));
    }

    /**
     * List ALL traces (no rolling window filter).
     *
     * @param limit  max number of traces to return (default 1000)
     * @param offset number of traces to skip (default 0)
     */
    @GetMapping("/all")
    public ResponseEntity<TracesResponse> getAllTraces(
            @RequestParam(defaultValue = DEFAULT_LIMIT) int limit,
            @RequestParam(defaultValue = "0") int offset) {
        // rows: the current page, total: count of ALL traces before pagination
        List<TraceModel> rows = traceRepository.findAllTraces(limit, offset);
        int total = traceRepository.countAllTraces();

        List<TraceSummary> traces = rows.stream()
                .map(this::toSummary)
                .toList();
        return ResponseEntity.ok(new TracesResponse(traces, total));
    }

    @GetMapping("/{traceId}")
    public ResponseEntity<TraceSpansResponse> getTrace(@PathVariable UUID traceId) {
        List<SpanModel> spans = spanRepository.findByTraceId(traceId);
        if (spans.isEmpty()) {
            return ResponseEntity.notFound().build();
        }


       
        List<SpanModel> ordered = buildTraceTree(spans);
        List<SpanResponse> spanResponses = ordered.stream()
                .map(this::toSpanResponse)
                .toList();
        return ResponseEntity.ok(new TraceSpansResponse(spanResponses));
    }

    private TraceSummary toSummary(TraceModel trace) {
        long durationMs = (trace.getEndTime() - trace.getStartTime()) / 1_000_000L;
        return new TraceSummary(
                trace.getTraceId(),
                trace.getRootService(),
                trace.getRootOperation(),
                trace.getSpanCount(),
                (int) durationMs,
                trace.getStartTime(),
                trace.isHasError() ? "error" : "ok");
    }

    private SpanResponse toSpanResponse(SpanModel span) {
        return new SpanResponse(
                span.getTraceId(),
                span.getSpanId(),
                span.getParentSpanId(),
                span.getService(),
                span.getOperation(),
                span.getStartTime(),
                span.getEndTime(),
                span.getStatus(),
                span.getTags());
    }

    /**
     * Builds the span tree in memory: index by span id, attach each span to its
     * parent, and collect the spans whose parent is not present as roots.
     */
    private List<SpanModel> buildTraceTree(List<SpanModel> spans) {
        Map<UUID, SpanModel> byId = new HashMap<>(spans.size());
        for (SpanModel span : spans) {
            byId.put(span.getSpanId(), span);
        }
        Set<UUID> spanIds = byId.keySet();

        Map<UUID, List<SpanModel>> children = new HashMap<>();
        List<SpanModel> roots = new ArrayList<>();
        for (SpanModel span : spans) {
            UUID parentId = span.getParentSpanId();
            if (parentId == null || !spanIds.contains(parentId)) {
                // no parent, or parent not (yet) ingested -> top level
                roots.add(span);
            } else {
                children.computeIfAbsent(parentId, ignored -> new ArrayList<>()).add(span);
            }
        }

        roots.sort(Comparator.comparingLong(SpanModel::getStartTime));

        List<SpanModel> ordered = new ArrayList<>(spans.size());
        Deque<SpanModel> stack = new ArrayDeque<>();
        for (int i = roots.size() - 1; i >= 0; i--) {
            stack.push(roots.get(i));
        }
        while (!stack.isEmpty()) {
            SpanModel node = stack.pop();
            ordered.add(node);
            List<SpanModel> kids = children.get(node.getSpanId());
            if (kids != null) {
                kids.sort(Comparator.comparingLong(SpanModel::getStartTime));
                for (int i = kids.size() - 1; i >= 0; i--) {
                    stack.push(kids.get(i));
                }
            }
        }
        return ordered;
    }


    public record TracesResponse(
            @JsonProperty("traces") List<TraceSummary> traces,
            @JsonProperty("total") int total) {
    }

    public record TraceSummary(
            @JsonProperty("trace_id") UUID traceId,
            @JsonProperty("root_service") String rootService,
            @JsonProperty("root_operation") String rootOperation,
            @JsonProperty("span_count") int spanCount,
            @JsonProperty("duration_ms") int durationMs,
            @JsonProperty("start_time") long startTime,
            @JsonProperty("status") String status) {
    }

    public record TraceSpansResponse(
            @JsonProperty("spans") List<SpanResponse> spans) {
    }

    public record SpanResponse(
            @JsonProperty("trace_id") UUID traceId,
            @JsonProperty("span_id") UUID spanId,
            @JsonProperty("parent_span_id") UUID parentSpanId,
            String service,
            String operation,
            @JsonProperty("start_time") long startTime,
            @JsonProperty("end_time") long endTime,
            String status,
            Map<String, String> tags) {
    }
}
