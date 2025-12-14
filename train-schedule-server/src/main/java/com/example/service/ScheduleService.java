package com.example.service;

import com.example.generator.DataGenerator;
import com.example.model.Schedule;
import com.example.model.ScheduleResponse;
import com.example.model.Station;
import com.example.model.Train;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScheduleService {
    private final DataGenerator dataGenerator;

    private final Map<String, List<ScheduleResponse>> stationScheduleCache =
            Collections.synchronizedMap(new LinkedHashMap<String, List<ScheduleResponse>>(100, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, List<ScheduleResponse>> eldest) {
                    return size() > 100;
                }
            });

    private final Map<String, List<ScheduleResponse>> searchCache = new ConcurrentHashMap<>();

    public Mono<List<ScheduleResponse>> getScheduleForStation(String stationName) {
        String cacheKey = "station:" + stationName.toLowerCase();
        List<ScheduleResponse> cached = stationScheduleCache.get(cacheKey);
        if (cached != null) {
            log.debug("Cache hit for station: {}", stationName);
            return Mono.just(cached);
        }

        return Mono.fromCallable(() -> {
            long startTime = System.currentTimeMillis();
            List<ScheduleResponse> result = getScheduleForStationOptimized(stationName);
            long endTime = System.currentTimeMillis();

            log.info("Processed request for station '{}' in {} ms, found {} results",
                    stationName, (endTime - startTime), result.size());

            stationScheduleCache.put(cacheKey, result);

            return result;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<ScheduleResponse>> getScheduleLimited(String stationName, int limit) {
        return getScheduleForStation(stationName)
                .map(list -> list.stream()
                        .limit(limit)
                        .collect(Collectors.toList()));
    }
    public Flux<ScheduleResponse> getScheduleForStationStream(String stationName) {
        return Mono.fromCallable(() -> getScheduleForStationOptimized(stationName))
                .flatMapMany(Flux::fromIterable)
                .delayElements(Duration.ofMillis(10))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnSubscribe(subscription ->
                        log.info("Starting stream for station: {}", stationName))
                .doOnComplete(() ->
                        log.info("Completed stream for station: {}", stationName));
    }


    private List<ScheduleResponse> getScheduleForStationOptimized(String stationName) {
        log.debug("Starting optimized processing for station: {}", stationName);

        // 1. ОПТИМИЗАЦИЯ: Поиск станций через индекс
        String searchTerm = stationName.toLowerCase();
        List<Station> filteredStations = dataGenerator.findStationsByNameContains(searchTerm);

        if (filteredStations.isEmpty()) {
            log.debug("No stations found for: {}", stationName);
            return Collections.emptyList();
        }

        log.debug("Found {} stations matching '{}'", filteredStations.size(), stationName);

        List<ScheduleResponse> result = new ArrayList<>();

        // 2. ОПТИМИЗАЦИЯ: Используем индекс расписания по станциям
        for (Station station : filteredStations) {
            List<Schedule> stationSchedules = dataGenerator.getSchedulesForStation(station.getId());

            if (!stationSchedules.isEmpty()) {
                Map<String, Train> trainCache = new HashMap<>();

                for (Schedule schedule : stationSchedules) {
                    Train train = trainCache.computeIfAbsent(
                            schedule.getTrainId(),
                            id -> dataGenerator.getTrainById(id)
                    );

                    if (train != null) {
                        ScheduleResponse response = createScheduleResponse(schedule, station, train);
                        result.add(response);
                    }
                }
            }
        }

        log.debug("After joins: {} records", result.size());

        // 3. ОПТИМИЗАЦИЯ: Одна сортировка по времени прибытия
        result.sort(Comparator.comparing(ScheduleResponse::getArrivalTime));

        log.debug("Final result: {} records", result.size());

        return result;
    }


    public Mono<Map<String, Object>> getScheduleForStationPaginated(String stationName, int page, int size) {
        return Mono.fromCallable(() -> {
            long startTime = System.currentTimeMillis();

            List<ScheduleResponse> allResults = getScheduleForStationOptimized(stationName);
            int total = allResults.size();
            int totalPages = (int) Math.ceil((double) total / size);

            // Пагинация
            int fromIndex = Math.min((page - 1) * size, total);
            int toIndex = Math.min(fromIndex + size, total);

            List<ScheduleResponse> pageResults = allResults.subList(fromIndex, toIndex);

            long endTime = System.currentTimeMillis();

            Map<String, Object> response = new HashMap<>();
            response.put("data", pageResults);
            response.put("page", page);
            response.put("size", size);
            response.put("total", total);
            response.put("totalPages", totalPages);
            response.put("processingTimeMs", endTime - startTime);

            return response;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<ScheduleResponse>> getScheduleForTrain(String trainNumber) {
        return Mono.fromCallable(() -> {
            long startTime = System.currentTimeMillis();

            // ОПТИМИЗАЦИЯ: Поиск поезда через индекс
            Train train = dataGenerator.getTrainNumberIndex().get(trainNumber.toLowerCase());
            if (train == null) {
                return Collections.<ScheduleResponse>emptyList();
            }

            List<Schedule> trainSchedules = dataGenerator.getSchedulesForTrain(train.getId());
            if (trainSchedules.isEmpty()) {
                return Collections.<ScheduleResponse>emptyList();
            }

            // ОПТИМИЗАЦИЯ: Группируем станции по ID для быстрого поиска
            Map<String, Station> stationCache = new HashMap<>();

            List<ScheduleResponse> result = new ArrayList<>();
            for (Schedule schedule : trainSchedules) {
                Station station = stationCache.computeIfAbsent(
                        schedule.getStationId(),
                        id -> dataGenerator.getStationById(id)
                );

                if (station != null) {
                    ScheduleResponse response = createScheduleResponse(schedule, station, train);
                    result.add(response);
                }
            }

            result.sort(Comparator.comparing(ScheduleResponse::getArrivalTime));

            long endTime = System.currentTimeMillis();
            log.info("Processed request for train '{}' in {} ms, found {} results",
                    trainNumber, (endTime - startTime), result.size());

            return result;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private ScheduleResponse createScheduleResponse(Schedule schedule, Station station, Train train) {
        ScheduleResponse response = new ScheduleResponse();
        response.setTrainNumber(train.getNumber());
        response.setStationName(station.getName());
        response.setArrivalTime(schedule.getArrival());
        response.setDepartureTime(schedule.getDeparture());
        response.setPlatform("Платформа " + schedule.getPlatform());
        response.setRoute(train.getRoute());
        response.setTrainType(train.getType());
        response.setTicketPrice(schedule.getTicketPrice());
        return response;
    }

    public Mono<Map<String, Object>> getSystemStats() {
        return Mono.fromCallable(() -> {
            Map<String, Object> stats = new HashMap<>();
            stats.put("totalTrains", dataGenerator.getTrains().size());
            stats.put("totalStations", dataGenerator.getStations().size());
            stats.put("totalSchedules", dataGenerator.getSchedules().size());
            stats.put("cacheSize", stationScheduleCache.size());
            stats.put("timestamp", new Date());
            stats.put("memoryUsedMB", (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / 1024 / 1024);
            return stats;
        }).subscribeOn(Schedulers.boundedElastic());
    }


    public Mono<Map<String, Object>> clearCache() {
        return Mono.fromCallable(() -> {
            int stationCacheSize = stationScheduleCache.size();
            int searchCacheSize = searchCache.size();

            stationScheduleCache.clear();
            searchCache.clear();

            Map<String, Object> result = new HashMap<>();
            result.put("message", "Cache cleared successfully");
            result.put("stationCacheCleared", stationCacheSize);
            result.put("searchCacheCleared", searchCacheSize);
            result.put("timestamp", new Date());

            log.info("Cache cleared: {} station entries, {} search entries",
                    stationCacheSize, searchCacheSize);

            return result;
        }).subscribeOn(Schedulers.boundedElastic());
    }


    public Mono<List<ScheduleResponse>> searchSchedules(String stationName, String trainType,
                                                        LocalDateTime fromDate, LocalDateTime toDate) {
        return Mono.fromCallable(() -> {
            long startTime = System.currentTimeMillis();

            List<ScheduleResponse> allResults = getScheduleForStationOptimized(stationName);

            List<ScheduleResponse> filteredResults = new ArrayList<>();
            for (ScheduleResponse response : allResults) {
                boolean matches = true;

                if (trainType != null && !trainType.isEmpty()) {
                    matches = matches && response.getTrainType().equalsIgnoreCase(trainType);
                }

                if (fromDate != null) {
                    matches = matches && !response.getArrivalTime().isBefore(fromDate);
                }

                if (toDate != null) {
                    matches = matches && !response.getArrivalTime().isAfter(toDate);
                }

                if (matches) {
                    filteredResults.add(response);
                }
            }

            filteredResults.sort(Comparator.comparing(ScheduleResponse::getArrivalTime));

            long endTime = System.currentTimeMillis();
            log.info("Search completed in {} ms, found {} results",
                    (endTime - startTime), filteredResults.size());

            return filteredResults;
        }).subscribeOn(Schedulers.boundedElastic());
    }
}