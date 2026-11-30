package com.complex.tracer.controllers;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.complex.tracer.models.SpanModel;
import com.complex.tracer.repository.SpanRepository;
import com.fasterxml.jackson.annotation.JsonProperty;

// @RequestMapping("/api")
@RestController
public class TracerController {

    private final SpanRepository spanRepository;

    public TracerController(SpanRepository spanRepository) {
        this.spanRepository = spanRepository;
    }
    
    @GetMapping("/health")
    public ResponseEntity<String> getHealth() {
        return ResponseEntity.ok("All good");
    }
    
    // public String getSpans() {
    //     //temp: hit emmitter for sample spans
        
    //     return "Start";
    // }
    
    @PostMapping("/spans")
    public ResponseEntity<String> getSpansOnce(@RequestBody SpanRequest spanRequest) {
        if (spanRequest.spans().size() < 1) {
            return ResponseEntity.ok("Span is empty");
        }
        List<Span> userSpans = spanRequest.spans();
        List<SpanModel> spansToSave = userSpans.stream()
                .map(span -> new SpanModel(
                        UUID.fromString(span.traceId()),
                        UUID.fromString(span.spanId()),
                        span.parentSpanId() == null ? null : UUID.fromString(span.parentSpanId()),
                        span.service(),
                        span.operation(),
                        span.startTime(),
                        span.endTime(),
                        span.status(),
                        span.tags()))
                .toList();
        spanRepository.saveAll(spansToSave);

        return ResponseEntity.ok("Spans saved");
    }

    public record SpanRequest(List<Span> spans) {}

    public record Span(
            @JsonProperty("trace_id") String traceId,
            @JsonProperty("span_id") String spanId,
            @JsonProperty("parent_span_id") String parentSpanId,
            String service,
            String operation,
            @JsonProperty("start_time") long startTime,
            @JsonProperty("end_time") long endTime,
            String status,
            Map<String, String> tags) {}
}
