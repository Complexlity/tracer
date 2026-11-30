package com.complex.tracer.controllers;

import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.annotation.JsonProperty;

import tools.jackson.databind.ObjectMapper;

// @RequestMapping("/api")
@RestController
public class TracerController {
    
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

        // System.out.println(userSpans.get(0));
        //         {
        //   "trace_id" : "de897ac2-b1d4-47df-88e6-4c7b3cd5e6e7",
        //   "span_id" : "266f4d02-f552-4759-b06b-07a397916f75",
        //   "parent_span_id" : "d5d45fae-b7bb-4d0b-8a25-a0aae21b35b0",
        //   "service" : "payment",
        //   "operation" : "capture",
        //   "start_time" : 1796043830801099118,
        //   "end_time" : 1796043830972099118,
        //   "status" : "ok",
        //   "tags" : { }
        // }

        System.out.println(new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(userSpans.get(0)));

        return ResponseEntity.ok("Hello");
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
