package com.complex.tracer.controllers;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.complex.tracer.service.TraceEvictionService;

import java.util.Map;

/**
 * Runtime control for the background eviction service.
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code POST /eviction/disable} — stop eviction immediately</li>
 *   <li>{@code POST /eviction/enable}  — resume eviction</li>
 *   <li>{@code GET  /eviction/status}  — return current enabled state</li>
 * </ul>
 */
@RequestMapping("/eviction")
@RestController
public class EvictionController {

    private final TraceEvictionService evictionService;

    public EvictionController(TraceEvictionService evictionService) {
        this.evictionService = evictionService;
    }

    @PostMapping("/disable")
    public ResponseEntity<Map<String, Object>> disable() {
        evictionService.setEvictionEnabled(false);
        return ResponseEntity.ok(Map.of("eviction", "disabled"));
    }

    @PostMapping("/enable")
    public ResponseEntity<Map<String, Object>> enable() {
        evictionService.setEvictionEnabled(true);
        return ResponseEntity.ok(Map.of("eviction", "enabled"));
    }

    @org.springframework.web.bind.annotation.GetMapping("/status")
    public ResponseEntity<Map<String, Object>> status() {
        return ResponseEntity.ok(Map.of("evictionEnabled", evictionService.isEvictionEnabled()));
    }
}
