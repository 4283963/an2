package com.factory.iotgateway.protocol;

import com.factory.iotgateway.dto.TimeSeriesData;

import java.util.List;
import java.util.Map;

public interface ProtocolParser {
    String getProtocolType();
    List<TimeSeriesData> parse(Map<String, Object> rawData, Map<String, String> context);
}
