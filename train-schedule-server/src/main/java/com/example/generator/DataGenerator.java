package com.example.generator;

import com.example.model.Schedule;
import com.example.model.Station;
import com.example.model.Train;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;

@Slf4j
@Component
public class DataGenerator {
    private static final String[] TRAIN_TYPES = {
            "Сапсан", "Ласточка", "Стриж", "Аллегро", "Невский Экспресс",
            "Гранд Экспресс", "Региональный", "Пригородный", "Скоростной"
    };

    private static final String[] CITIES = {
            "Москва", "Санкт-Петербург", "Нижний Новгород", "Казань",
            "Екатеринбург", "Новосибирск", "Сочи", "Калининград", "Владивосток",
            "Красноярск", "Омск", "Ростов-на-Дону", "Уфа", "Волгоград"
    };

    @Getter
    private List<Train> trains = new ArrayList<>();
    @Getter
    private List<Station> stations = new ArrayList<>();
    @Getter
    private List<Schedule> schedules = new ArrayList<>();

    @Getter
    private Map<String, Train> trainMap = new ConcurrentHashMap<>();
    @Getter
    private Map<String, Station> stationMap = new ConcurrentHashMap<>();
    @Getter
    private Map<String, Station> stationNameIndex = new ConcurrentHashMap<>();

    @Getter
    private Map<String, List<Schedule>> scheduleIndexByStation = new ConcurrentHashMap<>();

    @Getter
    private Map<String, List<Schedule>> scheduleIndexByTrain = new ConcurrentHashMap<>();

    @Getter
    private Map<String, List<Station>> stationIndexByCity = new ConcurrentHashMap<>();

    @Getter
    private Map<String, Train> trainNumberIndex = new ConcurrentHashMap<>();

    @Getter
    private List<Station> stationsSortedByName = new ArrayList<>();

    @PostConstruct
    public void init() {
        log.info("Starting data generation...");
        long startTime = System.currentTimeMillis();

        generateTrains(50000);
        generateStations(10000);
        generateSchedules(2000000);

        buildIndices();

        long endTime = System.currentTimeMillis();
        log.info("Data generation completed in {} ms", (endTime - startTime));
        log.info("Generated: {} trains, {} stations, {} schedules",
                trains.size(), stations.size(), schedules.size());
        log.info("Built indices: scheduleIndexByStation ({} entries), trainNumberIndex ({} entries)",
                scheduleIndexByStation.size(), trainNumberIndex.size());
    }

    private void generateTrains(int count) {
        Random random = new Random(42);
        for (int i = 0; i < count; i++) {
            Train train = new Train();
            train.setId("T" + i);
            String number = generateTrainNumber(random, i);
            train.setNumber(number);
            train.setRoute(generateRoute(random));
            train.setType(TRAIN_TYPES[random.nextInt(TRAIN_TYPES.length)]);
            train.setCapacity(150 + random.nextInt(351));
            trains.add(train);
        }
    }

    private void generateStations(int count) {
        Random random = new Random(42);
        for (int i = 0; i < count; i++) {
            Station station = new Station();
            station.setId("S" + i);
            String name = generateStationName(random, i);
            station.setName(name);
            String city = CITIES[random.nextInt(CITIES.length)];
            station.setCity(city);
            station.setRegion("Регион_" + (i % 50));
            stations.add(station);
        }
    }

    private void generateSchedules(int count) {
        Random random = new Random(42);
        int scheduleCounter = 0;

        for (Train train : trains) {
            int stationsInRoute = 5 + random.nextInt(11);
            List<Station> routeStations = selectRandomStations(stations, stationsInRoute, random);

            LocalDateTime currentTime = LocalDateTime.now()
                    .withHour(6)
                    .withMinute(0)
                    .plusDays(random.nextInt(30));

            for (Station station : routeStations) {
                if (scheduleCounter >= count) break;

                Schedule schedule = new Schedule();
                schedule.setTrainId(train.getId());
                schedule.setStationId(station.getId());

                if (routeStations.indexOf(station) > 0) {
                    int travelMinutes = 30 + random.nextInt(121);
                    currentTime = currentTime.plusMinutes(travelMinutes);
                }

                schedule.setArrival(currentTime);
                int stopDuration = 5 + random.nextInt(26);
                schedule.setDeparture(currentTime.plusMinutes(stopDuration));
                schedule.setPlatform(1 + random.nextInt(15));

                BigDecimal basePrice = switch (train.getType()) {
                    case "Сапсан", "Стриж" -> BigDecimal.valueOf(2000);
                    case "Ласточка", "Аллегро" -> BigDecimal.valueOf(1500);
                    default -> BigDecimal.valueOf(800);
                };

                BigDecimal distanceMultiplier = BigDecimal.valueOf(0.5 + random.nextDouble() * 2);
                BigDecimal price = basePrice.multiply(distanceMultiplier)
                        .setScale(2, RoundingMode.HALF_UP);
                schedule.setTicketPrice(price);

                schedules.add(schedule);
                scheduleCounter++;
                currentTime = schedule.getDeparture();
            }

            if (scheduleCounter >= count) break;
        }
    }

    private void buildIndices() {
        log.info("Building indices...");

        for (Train train : trains) {
            trainMap.put(train.getId(), train);
            trainNumberIndex.put(train.getNumber().toLowerCase(), train);
        }

        for (Station station : stations) {
            stationMap.put(station.getId(), station);
            stationNameIndex.put(station.getName().toLowerCase(), station);

            stationIndexByCity
                    .computeIfAbsent(station.getCity().toLowerCase(), k -> new ArrayList<>())
                    .add(station);
        }

        stationsSortedByName = new ArrayList<>(stations);
        stationsSortedByName.sort(Comparator.comparing(Station::getName));

        for (Schedule schedule : schedules) {

            scheduleIndexByStation
                    .computeIfAbsent(schedule.getStationId(), k -> new ArrayList<>())
                    .add(schedule);

            scheduleIndexByTrain
                    .computeIfAbsent(schedule.getTrainId(), k -> new ArrayList<>())
                    .add(schedule);
        }

        for (List<Schedule> scheduleList : scheduleIndexByStation.values()) {
            scheduleList.sort(Comparator.comparing(Schedule::getArrival));
        }

        for (List<Schedule> scheduleList : scheduleIndexByTrain.values()) {
            scheduleList.sort(Comparator.comparing(Schedule::getArrival));
        }

        log.info("Indices built successfully");
    }

    private String generateTrainNumber(Random random, int index) {
        String prefix = switch (random.nextInt(3)) {
            case 0 -> "";
            case 1 -> "ЭК";
            default -> "С";
        };
        return prefix + String.format("%03d", index % 1000) +
                (char)('А' + random.nextInt(5));
    }

    private String generateRoute(Random random) {
        String city1 = CITIES[random.nextInt(CITIES.length)];
        String city2;
        do {
            city2 = CITIES[random.nextInt(CITIES.length)];
        } while (city1.equals(city2));
        return city1 + " - " + city2;
    }

    private String generateStationName(Random random, int index) {
        String city = CITIES[random.nextInt(CITIES.length)];
        if (index % 100 == 0) {
            return city + " Главный вокзал";
        } else if (index % 50 == 0) {
            return city + " Курский вокзал";
        } else {
            String[] suffixes = {"", " Центральный", " Северный", " Южный", " Восточный", " Западный"};
            return city + suffixes[random.nextInt(suffixes.length)] + " вокзал";
        }
    }

    private List<Station> selectRandomStations(List<Station> allStations, int count, Random random) {
        List<Station> shuffled = new ArrayList<>(allStations);
        Collections.shuffle(shuffled, random);
        return new ArrayList<>(shuffled.subList(0, Math.min(count, shuffled.size())));
    }

    public Train getTrainById(String id) {
        return trainMap.get(id);
    }

    public Station getStationById(String id) {
        return stationMap.get(id);
    }

    public Station findStationByName(String name) {
        return stationNameIndex.get(name.toLowerCase());
    }

    public List<Station> findStationsByCity(String city) {
        return stationIndexByCity.getOrDefault(city.toLowerCase(), Collections.emptyList());
    }

    public List<Schedule> getSchedulesForStation(String stationId) {
        return scheduleIndexByStation.getOrDefault(stationId, Collections.emptyList());
    }

    public List<Schedule> getSchedulesForTrain(String trainId) {
        return scheduleIndexByTrain.getOrDefault(trainId, Collections.emptyList());
    }

    public List<Station> findStationsByNameContains(String searchTerm) {
        String searchLower = searchTerm.toLowerCase();
        return stations.stream()
                .filter(station -> station.getName().toLowerCase().contains(searchLower))
                .limit(100)
                .collect(Collectors.toList());
    }
}