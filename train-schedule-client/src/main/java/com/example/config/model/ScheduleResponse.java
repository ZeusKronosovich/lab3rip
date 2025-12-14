package com.example.config.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ScheduleResponse {
    private String trainNumber;
    private String stationName;
    private String arrivalTime;
    private String departureTime;
    private String platform;
    private String route;
    private String trainType;
    private BigDecimal ticketPrice;
}