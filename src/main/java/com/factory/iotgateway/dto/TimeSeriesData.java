package com.factory.iotgateway.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TimeSeriesData {
    private String measurement;
    private Map<String, String> tags;
    private Map<String, Object> fields;
    private Instant timestamp;
}
