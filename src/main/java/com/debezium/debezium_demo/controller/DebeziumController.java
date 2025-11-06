package com.debezium.debezium_demo.controller;

import com.debezium.debezium_demo.service.DebeziumService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

/**
 * REST controller for monitoring and controlling Debezium connector
 */
@Slf4j
@RestController
@RequestMapping("/api/debezium")
@RequiredArgsConstructor
public class DebeziumController {
    
    private final DebeziumService debeziumService;
    
    /**
     * Get the status of the Debezium connector
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("running", debeziumService.isRunning());
        status.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(status);
    }
    
    /**
     * Health check endpoint
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> health = new HashMap<>();
        if (debeziumService.isRunning()) {
            health.put("status", "UP");
            health.put("message", "Debezium connector is running");
        } else {
            health.put("status", "DOWN");
            health.put("message", "Debezium connector is not running");
        }
        return ResponseEntity.ok(health);
    }
}


