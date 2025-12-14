package com.example.config.controller;

import com.example.config.model.ScheduleResponse;
import com.example.config.service.TrainClientService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/client/schedule")
@RequiredArgsConstructor
public class ClientController {

    private final TrainClientService trainClientService;

    @GetMapping("/{station}")
    public Mono<ResponseEntity<?>> getSchedule(@PathVariable String station) {
        log.info("Client request for station: {}", station);

        return trainClientService.getSchedule(station)
                .map(schedules -> {
                    if (schedules.isEmpty()) {
                        return ResponseEntity.notFound().build();
                    }
                    return ResponseEntity.ok(schedules);
                })
                .defaultIfEmpty(ResponseEntity.notFound().build())
                .doOnSuccess(response ->
                        log.info("Client response prepared for station: {}", station))
                .doOnError(error ->
                        log.error("Client error for station {}: {}", station, error.getMessage()));
    }

    @GetMapping("/limited/{station}")
    public Mono<ResponseEntity<?>> getScheduleLimited(@PathVariable String station,
                                                      @RequestParam(defaultValue = "100") int limit) {
        log.info("Client limited request for station: {}, limit: {}", station, limit);

        return trainClientService.getScheduleLimited(station, limit)
                .map(schedules -> {
                    if (schedules.isEmpty()) {
                        return ResponseEntity.notFound().build();
                    }
                    return ResponseEntity.ok(schedules);
                })
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping(value = "/stream/{station}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ScheduleResponse> getScheduleStream(@PathVariable String station) {
        log.info("Client stream request for station: {}", station);

        return trainClientService.getScheduleStream(station)
                .doOnComplete(() ->
                        log.info("Client stream completed for station: {}", station))
                .doOnError(error ->
                        log.error("Client stream error for station {}: {}", station, error.getMessage()));
    }

    @GetMapping("/stats")
    public Mono<ResponseEntity<Map<String, Object>>> getServerStats() {
        return trainClientService.getServerStats()
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/health")
    public Mono<ResponseEntity<String>> healthCheck() {
        return trainClientService.healthCheck()
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.status(503).body("Health check failed"));
    }

    @GetMapping("/test")
    public Mono<ResponseEntity<String>> testEndpoint() {
        return Mono.just(ResponseEntity.ok("Client is running on port 8082"));
    }

    @GetMapping("/test-simple")
    public Mono<String> testSimple() {
        return Mono.just("Test works - " + System.currentTimeMillis());
    }
}