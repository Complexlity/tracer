package com.complex.tracer.controllers;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TracerController {
    
    @GetMapping("/health")
    public ResponseEntity<String> getHealth(){
        return ResponseEntity.ok("All good");
    }
}
