package com.complex.tracer.controllers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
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

    @Value("${eviction.window.seconds:60}")
    private int evictionWindowSeconds;

    public TracerController(SpanRepository spanRepository) {
        this.spanRepository = spanRepository;
    }

    @GetMapping("/health")
    public ResponseEntity<String> getHealth() {
        return ResponseEntity.ok("All good");
    }

   
    @GetMapping("/spans")
    public ResponseEntity<Map<String, Object>> getAllSpans(){
        List<SpanModel> spans = spanRepository.findAll();
        return ResponseEntity.ok(Map.of("length", spans.size(),  "spans", spans ));
    }

    @PostMapping("/spans")
    @Transactional
    public ResponseEntity<String> postSpans(@RequestBody SpanRequest spanRequest) {
        
        // spanRepository.clearIngestedData(); // TEMP: remove after testing.
        if (spanRequest.spans().size() < 1) {
            return ResponseEntity.ok("Span is empty");
        }
        List<Span> userSpans = spanRequest.spans();
        System.out.println("Span Length   " + userSpans.size());
        Instant now = Instant.now();
        long cutOffInNanos = now.getEpochSecond() * 1_000_000_000L + now.getNano()
                - Duration.ofSeconds(evictionWindowSeconds).toNanos();
        List<SpanModel> spansToSave = userSpans.stream()
                .filter(span -> {
                    boolean isValid = span.startTime() >= cutOffInNanos;
                    System.out.println("Span endtime " + span.startTime());
                    System.out.println("Cut Off " + cutOffInNanos);
                    double diffInSeconds = (span.startTime() - cutOffInNanos) / 1_000_000_000.0;
System.out.println("Difference in seconds: " + diffInSeconds);

                    System.out.println("is valid " + isValid);

                    return isValid; 
    })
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
        System.out.println("Inserting into database...." + spansToSave.size());
        spanRepository.ingestSpans(spansToSave);

        return ResponseEntity.ok("We might be back");
    }

    public record SpanRequest(List<Span> spans) {
    }

    public record Span(
            @JsonProperty("trace_id") String traceId,
            @JsonProperty("span_id") String spanId,
            @JsonProperty("parent_span_id") String parentSpanId,
            String service,
            String operation,
            @JsonProperty("start_time") long startTime,
            @JsonProperty("end_time") long endTime,
            String status,
            Map<String, String> tags) {
    }
}
