package com.example.config.service;

import com.example.config.model.ScheduleResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class TrainClientService {

    private final WebClient trainWebClient;

    @Value("${client.retry.max-attempts:2}")
    private int maxRetryAttempts;

    @Value("${client.retry.backoff-delay:5000}")
    private long backoffDelay;

    public Mono<List<ScheduleResponse>> getSchedule(String station) {
        return trainWebClient.get()
                .uri("/api/schedule/{station}", station)
                .retrieve()
                .bodyToMono(new ParameterizedTypeReference<List<ScheduleResponse>>() {})
                .onErrorResume(WebClientResponseException.class, e -> {
                    log.error("HTTP error {} for station {}: {}",
                            e.getStatusCode(), station, e.getMessage());
                    return Mono.just(Collections.emptyList());
                });
    }

    public Mono<List<ScheduleResponse>> getScheduleLimited(String station, int limit) {
        return trainWebClient.get()
                .uri("/api/schedule/limited/{station}?limit={limit}", station, limit)
                .retrieve()
                .bodyToMono(new ParameterizedTypeReference<List<ScheduleResponse>>() {})
                .onErrorResume(e -> {
                    log.error("Error in limited request: {}", e.getMessage());
                    return Mono.just(Collections.emptyList());
                });
    }

    public Flux<ScheduleResponse> getScheduleStream(String station) {
        log.info("Starting stream request for station: {}", station);

        return trainWebClient.get()
                .uri("/api/schedule/stream/{station}", station)
                .accept(org.springframework.http.MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .bodyToFlux(ScheduleResponse.class)
                .timeout(Duration.ofSeconds(300))
                .retryWhen(Retry.backoff(Math.min(2, maxRetryAttempts), Duration.ofSeconds(5))
                        .filter(this::isRetryableError))
                .doOnSubscribe(subscription ->
                        log.info("Subscribed to stream for station: {}", station))
                .doOnNext(item ->
                        log.debug("Received stream item: {} at {}", item.getTrainNumber(), item.getStationName()))
                .doOnComplete(() ->
                        log.info("Stream completed for station: {}", station))
                .doOnError(error ->
                        log.error("Stream error for station {}: {}", station, error.getMessage()));
    }

    public Mono<Map<String, Object>> getServerStats() {
        return trainWebClient.get()
                .uri("/api/schedule/stats")
                .retrieve()
                .bodyToMono(new ParameterizedTypeReference<Map<String, Object>>() {})
                .timeout(Duration.ofSeconds(30))
                .onErrorResume(e -> {
                    log.error("Error fetching server stats: {}", e.getMessage());
                    return Mono.just(Collections.singletonMap("error", "Unable to fetch stats"));
                });
    }

    public Mono<String> healthCheck() {
        return trainWebClient.get()
                .uri("/api/schedule/health")
                .retrieve()
                .bodyToMono(String.class)
                .timeout(Duration.ofSeconds(10))
                .onErrorResume(e -> Mono.just("Server unavailable: " + e.getMessage()));
    }

    private boolean isRetryableError(Throwable throwable) {
        if (throwable instanceof WebClientResponseException) {
            WebClientResponseException ex = (WebClientResponseException) throwable;
            return ex.getStatusCode().is5xxServerError() ||
                    ex.getStatusCode() == HttpStatus.REQUEST_TIMEOUT;
        }
        return throwable instanceof java.util.concurrent.TimeoutException;
    }
}