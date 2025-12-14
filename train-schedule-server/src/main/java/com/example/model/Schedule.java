package com.example.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Schedule {
    private String trainId;
    private String stationId;
    private LocalDateTime arrival;
    private LocalDateTime departure;
    private int platform;
    private BigDecimal ticketPrice;
}