package com.example.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ScheduleResponse {
    private String trainNumber;
    private String stationName;
    private LocalDateTime arrivalTime;
    private LocalDateTime departureTime;
    private String platform;
    private String route;
    private String trainType;
    private BigDecimal ticketPrice;
}