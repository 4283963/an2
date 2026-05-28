package com.factory.iotgateway.service;

import com.factory.iotgateway.config.InfluxDBConfig;
import com.factory.iotgateway.dto.TimeSeriesData;
import com.influxdb.client.WriteApi;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class InfluxDBService {

    private final InfluxDBConfig influxDBConfig;
    private WriteApi writeApi;
    private WriteApiBlocking writeApiBlocking;

    @Autowired
    public InfluxDBService(com.influxdb.client.InfluxDBClient influxDBClient,
                           InfluxDBConfig influxDBConfig) {
        this.influxDBConfig = influxDBConfig;
        this.writeApi = influxDBClient.makeWriteApi();
        this.writeApiBlocking = influxDBClient.getWriteApiBlocking();
    }

    public void writeTimeSeriesData(List<TimeSeriesData> dataList) {
        if (dataList == null || dataList.isEmpty()) {
            log.warn("写入数据为空，跳过");
            return;
        }

        try {
            List<Point> points = convertToPoints(dataList);
            writeApiBlocking.writePoints(influxDBConfig.getBucket(), influxDBConfig.getOrg(), points);
            log.info("成功写入 {} 条时序数据到 InfluxDB，bucket: {}", points.size(), influxDBConfig.getBucket());
        } catch (Exception e) {
            log.error("写入 InfluxDB 失败: {}", e.getMessage(), e);
            throw new RuntimeException("写入时序数据库失败: " + e.getMessage(), e);
        }
    }

    public void writeTimeSeriesDataAsync(List<TimeSeriesData> dataList) {
        if (dataList == null || dataList.isEmpty()) {
            log.warn("异步写入数据为空，跳过");
            return;
        }

        try {
            List<Point> points = convertToPoints(dataList);
            writeApi.writePoints(influxDBConfig.getBucket(), influxDBConfig.getOrg(), points);
            log.info("异步写入 {} 条时序数据到 InfluxDB，bucket: {}", points.size(), influxDBConfig.getBucket());
        } catch (Exception e) {
            log.error("异步写入 InfluxDB 失败: {}", e.getMessage(), e);
            throw new RuntimeException("异步写入时序数据库失败: " + e.getMessage(), e);
        }
    }

    private List<Point> convertToPoints(List<TimeSeriesData> dataList) {
        List<Point> points = new ArrayList<>();

        for (TimeSeriesData data : dataList) {
            Point point = Point.measurement(data.getMeasurement());

            if (data.getTags() != null) {
                for (Map.Entry<String, String> tag : data.getTags().entrySet()) {
                    if (tag.getValue() != null && !tag.getValue().isEmpty()) {
                        point.addTag(tag.getKey(), tag.getValue());
                    }
                }
            }

            if (data.getFields() != null) {
                for (Map.Entry<String, Object> field : data.getFields().entrySet()) {
                    Object value = field.getValue();
                    if (value == null) {
                        continue;
                    }
                    if (value instanceof Integer) {
                        point.addField(field.getKey(), (Integer) value);
                    } else if (value instanceof Long) {
                        point.addField(field.getKey(), (Long) value);
                    } else if (value instanceof Float) {
                        point.addField(field.getKey(), (Float) value);
                    } else if (value instanceof Double) {
                        point.addField(field.getKey(), (Double) value);
                    } else if (value instanceof Boolean) {
                        point.addField(field.getKey(), (Boolean) value);
                    } else if (value instanceof Number) {
                        point.addField(field.getKey(), ((Number) value).doubleValue());
                    } else {
                        point.addField(field.getKey(), String.valueOf(value));
                    }
                }
            }

            if (data.getTimestamp() != null) {
                point.time(data.getTimestamp(), WritePrecision.NS);
            }

            points.add(point);
        }

        return points;
    }

    public void writeGatewayLog(String gatewayId, String level, String message) {
        try {
            Point point = Point.measurement("gateway_log")
                    .addTag("gatewayId", gatewayId)
                    .addTag("level", level)
                    .addField("message", message);

            writeApiBlocking.writePoint(influxDBConfig.getBucketLog(), influxDBConfig.getOrg(), point);
            log.debug("写入网关日志: gatewayId={}, level={}, message={}", gatewayId, level, message);
        } catch (Exception e) {
            log.error("写入网关日志失败: {}", e.getMessage(), e);
        }
    }
}
