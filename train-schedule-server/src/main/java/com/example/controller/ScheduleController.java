package com.example.controller;

import com.example.model.ScheduleResponse;
import com.example.service.ScheduleService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
@RestController
@RequestMapping("/api/schedule")
@RequiredArgsConstructor
@CrossOrigin(origins = "http://localhost:8082")
public class ScheduleController {
    private final ScheduleService scheduleService;

    @GetMapping("/{station}")
    public Mono<ResponseEntity<List<ScheduleResponse>>> getSchedule(
            @PathVariable String station) {
        log.info("Received request for station: {}", station);

        return scheduleService.getScheduleForStation(station)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build())
                .doOnSuccess(response ->
                        log.info("Successfully processed request for station: {}", station))
                .doOnError(error ->
                        log.error("Error processing request for station {}: {}", station, error.getMessage()));
    }

    @GetMapping(value = "/stream/{station}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ScheduleResponse> getScheduleStream(@PathVariable String station) {
        log.info("Starting stream request for station: {}", station);

        return scheduleService.getScheduleForStationStream(station)
                .doOnNext(item ->
                        log.debug("Streaming item: {} - {}", item.getTrainNumber(), item.getStationName()))
                .doOnComplete(() ->
                        log.info("Completed streaming for station: {}", station))
                .doOnError(error ->
                        log.error("Error in stream for station {}: {}", station, error.getMessage()));
    }

    @GetMapping("/paginated/{station}")
    public Mono<ResponseEntity<Map<String, Object>>> getSchedulePaginated(
            @PathVariable String station,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "50") int size) {

        log.info("Received paginated request for station: {}, page: {}, size: {}", station, page, size);

        return scheduleService.getScheduleForStationPaginated(station, page, size)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/train/{trainNumber}")
    public Mono<ResponseEntity<List<ScheduleResponse>>> getScheduleForTrain(
            @PathVariable String trainNumber) {

        log.info("Received request for train: {}", trainNumber);

        return scheduleService.getScheduleForTrain(trainNumber)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/search/{station}")
    public Mono<ResponseEntity<List<ScheduleResponse>>> searchSchedules(
            @PathVariable String station,
            @RequestParam(required = false) String trainType,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime fromDate,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime toDate) {

        log.info("Search request for station: {}, trainType: {}, from: {}, to: {}",
                station, trainType, fromDate, toDate);

        return scheduleService.searchSchedules(station, trainType, fromDate, toDate)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/limited/{station}")
    public Mono<ResponseEntity<List<ScheduleResponse>>> getScheduleLimited(
            @PathVariable String station,
            @RequestParam(defaultValue = "100") int limit) {

        log.info("Received limited request for station: {}, limit: {}", station, limit);

        return scheduleService.getScheduleForStation(station)
                .map(list -> {
                    List<ScheduleResponse> limited = list.stream()
                            .limit(limit)
                            .collect(Collectors.toList());
                    return ResponseEntity.ok(limited);
                })
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/stats")
    public Mono<ResponseEntity<Map<String, Object>>> getSystemStats() {
        return scheduleService.getSystemStats()
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @PostMapping("/cache/clear")
    public Mono<ResponseEntity<Map<String, Object>>> clearCache() {
        log.info("Received cache clear request");

        return scheduleService.clearCache()
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/health")
    public Mono<ResponseEntity<String>> healthCheck() {
        return Mono.just(ResponseEntity.ok("Server is running with optimized performance"));
    }


}

