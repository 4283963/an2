package com.factory.iotgateway.pipeline;

import com.factory.iotgateway.dto.ByteDataFrame;
import com.factory.iotgateway.dto.GatewayCollectRequest;
import com.factory.iotgateway.dto.TimeSeriesData;
import com.factory.iotgateway.filter.DataCleaningFilter;
import com.factory.iotgateway.protocol.ProtocolParser;
import com.factory.iotgateway.service.InfluxDBService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class DataPipeline {

    private final Map<String, ProtocolParser> parserRegistry = new ConcurrentHashMap<>();
    private final InfluxDBService influxDBService;
    private final DataCleaningFilter dataCleaningFilter;

    private static final int MAX_PAYLOAD_SIZE = 1024 * 1024;
    private static final int MIN_FRAME_SIZE = 5;

    public DataPipeline(List<ProtocolParser> parsers, InfluxDBService influxDBService,
                        DataCleaningFilter dataCleaningFilter) {
        this.influxDBService = influxDBService;
        this.dataCleaningFilter = dataCleaningFilter;
        for (ProtocolParser parser : parsers) {
            registerParser(parser);
        }
        log.info("DataPipeline 初始化完成，已注册协议解析器: {}", parserRegistry.keySet());
    }

    public void registerParser(ProtocolParser parser) {
        parserRegistry.put(parser.getProtocolType().toUpperCase(), parser);
        log.info("注册协议解析器: {}", parser.getProtocolType());
    }

    public List<TimeSeriesData> processBinary(byte[] payload, GatewayCollectRequest request) {
        log.info("处理二进制网关数据: gatewayId={}, protocolType={}, payloadSize={} bytes",
                request.getGatewayId(), request.getProtocolType(),
                payload != null ? payload.length : 0);

        validateBinaryPayload(payload);

        ByteDataFrame frame = ByteDataFrame.builder()
                .rawData(payload)
                .offset(0)
                .length(payload.length)
                .protocolType(request.getProtocolType())
                .build();

        validateFrameBounds(frame, 0, payload.length);

        return process(request);
    }

    public void validateBinaryPayload(byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("二进制数据为空");
        }
        if (payload.length == 0) {
            throw new IllegalArgumentException("二进制数据长度为0");
        }
        if (payload.length > MAX_PAYLOAD_SIZE) {
            throw new IllegalArgumentException(
                    String.format("二进制数据超过最大限制: %d bytes > %d bytes",
                            payload.length, MAX_PAYLOAD_SIZE));
        }
        if (payload.length < MIN_FRAME_SIZE) {
            throw new IllegalArgumentException(
                    String.format("二进制数据长度不足: %d bytes < %d bytes",
                            payload.length, MIN_FRAME_SIZE));
        }
        log.debug("二进制数据校验通过: length={} bytes", payload.length);
    }

    public void validateFrameBounds(ByteDataFrame frame, int offset, int length) {
        if (frame == null) {
            throw new IllegalArgumentException("数据帧为空");
        }
        if (frame.getRawData() == null) {
            throw new IllegalArgumentException("数据帧原始字节数组为空");
        }

        if (offset < 0) {
            throw new IndexOutOfBoundsException(
                    String.format("帧偏移量不能为负: offset=%d", offset));
        }
        if (length < 0) {
            throw new IndexOutOfBoundsException(
                    String.format("帧长度不能为负: length=%d", length));
        }
        if (offset + length > frame.getRawData().length) {
            throw new IndexOutOfBoundsException(
                    String.format("帧边界越界: offset+length=%d > rawDataLength=%d",
                            offset + length, frame.getRawData().length));
        }
        if (offset + length > frame.getOffset() + frame.getLength()) {
            throw new IndexOutOfBoundsException(
                    String.format("帧逻辑边界越界: accessEnd=%d > frameEnd=%d",
                            offset + length, frame.getOffset() + frame.getLength()));
        }
        log.debug("帧边界校验通过: offset={}, length={}, rawLength={}",
                offset, length, frame.getRawData().length);
    }

    public void checkByteAccess(byte[] data, int index, int accessLength) {
        if (data == null) {
            throw new IllegalArgumentException("字节数组为空");
        }
        if (index < 0) {
            throw new IndexOutOfBoundsException(
                    String.format("访问索引不能为负: index=%d", index));
        }
        if (accessLength < 0) {
            throw new IndexOutOfBoundsException(
                    String.format("访问长度不能为负: accessLength=%d", accessLength));
        }
        if (index + accessLength > data.length) {
            throw new IndexOutOfBoundsException(
                    String.format("字节数组访问越界: index=%d, accessLength=%d, arrayLength=%d, maxAccess=%d",
                            index, accessLength, data.length, index + accessLength));
        }
    }

    public List<TimeSeriesData> process(GatewayCollectRequest request) {
        log.info("开始处理网关数据: gatewayId={}, protocolType={}, dataPoints={}",
                request.getGatewayId(), request.getProtocolType(), request.getDataPoints().size());

        String protocolType = request.getProtocolType().toUpperCase();
        ProtocolParser parser = parserRegistry.get(protocolType);

        if (parser == null) {
            throw new IllegalArgumentException("不支持的协议类型: " + protocolType +
                    "，支持的协议: " + parserRegistry.keySet());
        }

        List<TimeSeriesData> allTimeSeriesData = new ArrayList<>();
        Instant pipelineTimestamp = request.getTimestamp() != null ? request.getTimestamp() : Instant.now();

        for (GatewayCollectRequest.DataPoint dataPoint : request.getDataPoints()) {
            Map<String, String> context = buildContext(request, dataPoint, pipelineTimestamp);

            Map<String, Object> values = dataPoint.getValues();
            if (values == null || values.isEmpty()) {
                log.warn("数据点为空，跳过: deviceId={}", dataPoint.getDeviceId());
                continue;
            }

            if (values.containsKey("rawBytes")) {
                Object rawBytesObj = values.get("rawBytes");
                if (rawBytesObj instanceof List) {
                    @SuppressWarnings("unchecked")
                    List<Integer> rawBytesList = (List<Integer>) rawBytesObj;
                    byte[] rawBytes = new byte[rawBytesList.size()];
                    for (int i = 0; i < rawBytesList.size(); i++) {
                        rawBytes[i] = rawBytesList.get(i).byteValue();
                    }
                    checkByteAccess(rawBytes, 0, rawBytes.length);
                    log.debug("数据点字节流边界校验通过: deviceId={}, byteLength={}",
                            dataPoint.getDeviceId(), rawBytes.length);
                }
            }

            if (values.containsKey("rawValues")) {
                Object rawValuesObj = values.get("rawValues");
                if (rawValuesObj instanceof List) {
                    @SuppressWarnings("unchecked")
                    List<Integer> rawValues = (List<Integer>) rawValuesObj;
                    int expectedLength = values.containsKey("length") ? ((Number) values.get("length")).intValue() : rawValues.size();
                    if (rawValues.size() < expectedLength) {
                        throw new IndexOutOfBoundsException(
                                String.format("寄存器值数组长度不足: expected=%d, actual=%d",
                                        expectedLength, rawValues.size()));
                    }
                    log.debug("寄存器值边界校验通过: deviceId={}, registerCount={}",
                            dataPoint.getDeviceId(), rawValues.size());
                }
            }

            try {
                List<TimeSeriesData> parsedData = parser.parse(values, context);
                allTimeSeriesData.addAll(parsedData);
                log.debug("数据点解析完成: deviceId={}, 解析出 {} 条时序数据",
                        dataPoint.getDeviceId(), parsedData.size());
            } catch (IndexOutOfBoundsException e) {
                log.error("数据点解析时发生边界越界: deviceId={}, error={}",
                        dataPoint.getDeviceId(), e.getMessage(), e);
                throw new IllegalArgumentException("数据解析边界越界，数据可能不完整: " + e.getMessage(), e);
            } catch (Exception e) {
                log.error("解析数据点失败: deviceId={}, error={}", dataPoint.getDeviceId(), e.getMessage(), e);
                throw e;
            }
        }

        if (!allTimeSeriesData.isEmpty()) {
            log.info("协议转换完成，共 {} 条时序数据，开始数据清洗", allTimeSeriesData.size());
            List<TimeSeriesData> cleanedData = dataCleaningFilter.filter(allTimeSeriesData);

            if (!cleanedData.isEmpty()) {
                log.info("数据清洗完成，共 {} 条有效数据，开始写入 InfluxDB", cleanedData.size());
                influxDBService.writeTimeSeriesData(cleanedData);
                log.info("InfluxDB 写入完成，共 {} 条数据", cleanedData.size());
            } else {
                log.warn("数据清洗后无有效数据，跳过写入");
            }
            allTimeSeriesData = cleanedData;
        } else {
            log.warn("没有有效的时序数据需要写入");
        }

        return allTimeSeriesData;
    }

    private Map<String, String> buildContext(GatewayCollectRequest request,
                                             GatewayCollectRequest.DataPoint dataPoint,
                                             Instant pipelineTimestamp) {
        Map<String, String> context = new HashMap<>();

        context.put("gatewayId", request.getGatewayId());
        context.put("protocolType", request.getProtocolType());

        if (request.getPipelineId() != null) {
            context.put("pipelineId", request.getPipelineId());
        }

        if (dataPoint.getDeviceId() != null) {
            context.put("deviceId", dataPoint.getDeviceId());
        }
        if (dataPoint.getDeviceName() != null) {
            context.put("deviceName", dataPoint.getDeviceName());
        }
        if (dataPoint.getLineId() != null) {
            context.put("lineId", dataPoint.getLineId());
        }
        if (dataPoint.getLineName() != null) {
            context.put("lineName", dataPoint.getLineName());
        }

        Instant dataPointTimestamp = dataPoint.getTimestamp() != null
                ? dataPoint.getTimestamp()
                : pipelineTimestamp;
        context.put("timestamp", dataPointTimestamp.toString());

        return context;
    }
}
