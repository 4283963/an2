package com.factory.iotgateway.protocol;

import com.factory.iotgateway.dto.TimeSeriesData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
public class ModbusDataParser implements ProtocolParser {

    @Override
    public String getProtocolType() {
        return "MODBUS";
    }

    @Override
    public List<TimeSeriesData> parse(Map<String, Object> rawData, Map<String, String> context) {
        List<TimeSeriesData> result = new ArrayList<>();

        try {
            ModbusRegisterData registerData = convertToModbusData(rawData);
            Instant timestamp = context.containsKey("timestamp")
                    ? Instant.parse(context.get("timestamp"))
                    : Instant.now();

            Map<String, String> tags = new HashMap<>(context);
            tags.remove("timestamp");
            tags.put("slaveId", registerData.getSlaveId());
            tags.put("registerAddress", String.valueOf(registerData.getRegisterAddress()));
            tags.put("registerType", registerData.getRegisterType());
            tags.put("functionCode", registerData.getFunctionCode());
            tags.put("protocol", "MODBUS");

            if (registerData.getUnit() != null && !registerData.getUnit().isEmpty()) {
                tags.put("unit", registerData.getUnit());
            }

            Map<String, Object> fields = new HashMap<>();
            Object parsedValue = parseModbusValue(registerData);
            fields.put("value", parsedValue);
            fields.put("rawValue", registerData.getRawValues());

            String measurement = "modbus_measure";
            if (context.containsKey("lineId")) {
                measurement = "line_" + context.get("lineId") + "_modbus";
            }

            TimeSeriesData data = TimeSeriesData.builder()
                    .measurement(measurement)
                    .tags(tags)
                    .fields(fields)
                    .timestamp(timestamp)
                    .build();

            result.add(data);
            log.debug("解析 Modbus 数据成功: slaveId={}, address={}, value={}",
                    registerData.getSlaveId(), registerData.getRegisterAddress(), parsedValue);
        } catch (Exception e) {
            log.error("解析 Modbus 数据失败: {}", e.getMessage(), e);
            throw new RuntimeException("Modbus 数据解析失败: " + e.getMessage(), e);
        }

        return result;
    }

    private ModbusRegisterData convertToModbusData(Map<String, Object> rawData) {
        ModbusRegisterData.ModbusRegisterDataBuilder builder = ModbusRegisterData.builder();

        if (rawData.get("slaveId") != null) {
            builder.slaveId(String.valueOf(rawData.get("slaveId")));
        }
        if (rawData.get("registerAddress") != null) {
            builder.registerAddress(((Number) rawData.get("registerAddress")).intValue());
        }
        if (rawData.get("registerType") != null) {
            builder.registerType(String.valueOf(rawData.get("registerType")));
        }
        if (rawData.get("functionCode") != null) {
            builder.functionCode(String.valueOf(rawData.get("functionCode")));
        }
        if (rawData.get("rawValues") != null) {
            builder.rawValues((List<Integer>) rawData.get("rawValues"));
        }
        if (rawData.get("dataType") != null) {
            builder.dataType(String.valueOf(rawData.get("dataType")));
        }
        if (rawData.get("length") != null) {
            builder.length(((Number) rawData.get("length")).intValue());
        }
        if (rawData.get("unit") != null) {
            builder.unit(String.valueOf(rawData.get("unit")));
        }
        if (rawData.get("scale") != null) {
            builder.scale(((Number) rawData.get("scale")).doubleValue());
        }
        if (rawData.get("offset") != null) {
            builder.offset(((Number) rawData.get("offset")).doubleValue());
        }

        return builder.build();
    }

    private Object parseModbusValue(ModbusRegisterData registerData) {
        List<Integer> rawValues = registerData.getRawValues();
        if (rawValues == null || rawValues.isEmpty()) {
            return null;
        }

        String dataType = registerData.getDataType() != null ? registerData.getDataType() : "INT16";
        Double scale = registerData.getScale() != null ? registerData.getScale() : 1.0;
        Double offset = registerData.getOffset() != null ? registerData.getOffset() : 0.0;

        Object parsedValue;
        switch (dataType.toUpperCase()) {
            case "INT16":
                parsedValue = (short) (rawValues.get(0) & 0xFFFF);
                break;
            case "UINT16":
                parsedValue = rawValues.get(0) & 0xFFFF;
                break;
            case "INT32":
                if (rawValues.size() >= 2) {
                    int value = ((rawValues.get(0) & 0xFFFF) << 16) | (rawValues.get(1) & 0xFFFF);
                    parsedValue = value;
                } else {
                    parsedValue = rawValues.get(0);
                }
                break;
            case "UINT32":
                if (rawValues.size() >= 2) {
                    long value = ((long) (rawValues.get(0) & 0xFFFF) << 16) | (rawValues.get(1) & 0xFFFF);
                    parsedValue = value;
                } else {
                    parsedValue = (rawValues.get(0) & 0xFFFF);
                }
                break;
            case "FLOAT32":
                if (rawValues.size() >= 2) {
                    int bits = ((rawValues.get(0) & 0xFFFF) << 16) | (rawValues.get(1) & 0xFFFF);
                    parsedValue = Float.intBitsToFloat(bits);
                } else {
                    parsedValue = (float) rawValues.get(0);
                }
                break;
            case "FLOAT64":
                if (rawValues.size() >= 4) {
                    long bits = ((long) (rawValues.get(0) & 0xFFFF) << 48) |
                            ((long) (rawValues.get(1) & 0xFFFF) << 32) |
                            ((long) (rawValues.get(2) & 0xFFFF) << 16) |
                            (rawValues.get(3) & 0xFFFF);
                    parsedValue = Double.longBitsToDouble(bits);
                } else {
                    parsedValue = (double) rawValues.get(0);
                }
                break;
            default:
                parsedValue = rawValues;
        }

        if (parsedValue instanceof Number) {
            double scaled = ((Number) parsedValue).doubleValue() * scale + offset;
            if (parsedValue instanceof Integer || parsedValue instanceof Long) {
                parsedValue = scaled;
            } else if (parsedValue instanceof Float) {
                parsedValue = (float) scaled;
            } else {
                parsedValue = scaled;
            }
        }

        return parsedValue;
    }
}
