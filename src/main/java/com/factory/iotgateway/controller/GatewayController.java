package com.factory.iotgateway.controller;

import com.factory.iotgateway.dto.GatewayCollectRequest;
import com.factory.iotgateway.dto.TimeSeriesData;
import com.factory.iotgateway.pipeline.DataPipeline;
import com.factory.iotgateway.protocol.BinaryFrameParser;
import com.factory.iotgateway.service.InfluxDBService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.time.Instant;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/v1/gateway")
@RequiredArgsConstructor
public class GatewayController {

    private final DataPipeline dataPipeline;
    private final InfluxDBService influxDBService;
    private final BinaryFrameParser binaryFrameParser;

    @PostMapping(value = "/collect",
            consumes = {MediaType.APPLICATION_JSON_VALUE},
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> collect(@Valid @RequestBody GatewayCollectRequest request) {
        log.info("收到网关数据上报: gatewayId={}, protocol={}, dataPoints={}",
                request.getGatewayId(), request.getProtocolType(), request.getDataPoints().size());

        long startTime = System.currentTimeMillis();
        String gatewayId = request.getGatewayId();

        try {
            List<TimeSeriesData> processedData = dataPipeline.process(request);

            long duration = System.currentTimeMillis() - startTime;
            log.info("网关数据处理完成: gatewayId={}, 处理耗时={}ms, 写入数据点={}",
                    gatewayId, duration, processedData.size());

            influxDBService.writeGatewayLog(gatewayId, "INFO",
                    "数据处理成功，写入 " + processedData.size() + " 条数据，耗时 " + duration + "ms");

            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("code", 200);
            response.put("message", "数据接收并处理成功");
            response.put("timestamp", Instant.now().toString());
            response.put("gatewayId", gatewayId);
            response.put("processedCount", processedData.size());
            response.put("durationMs", duration);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("网关数据处理失败: gatewayId={}, error={}", gatewayId, e.getMessage(), e);

            influxDBService.writeGatewayLog(gatewayId, "ERROR",
                    "数据处理失败: " + e.getMessage());

            throw e;
        }
    }

    @PostMapping(value = "/collect",
            consumes = {MediaType.APPLICATION_OCTET_STREAM_VALUE, "application/x-modbus", "application/x-opcua"},
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> collectBinary(
            @RequestBody byte[] payload,
            HttpServletRequest request) throws IOException {

        long startTime = System.currentTimeMillis();
        String contentType = request.getContentType();

        Map<String, String> headers = new HashMap<>();
        Enumeration<String> headerNames = request.getHeaderNames();
        while (headerNames.hasMoreElements()) {
            String name = headerNames.nextElement();
            headers.put(name, request.getHeader(name));
        }

        String gatewayId = headers.getOrDefault("X-Gateway-Id", "GATEWAY-BIN");
        log.info("收到网关二进制数据上报: gatewayId={}, contentType={}, payloadSize={} bytes",
                gatewayId, contentType, payload != null ? payload.length : 0);

        try {
            if (payload == null || payload.length == 0) {
                throw new IllegalArgumentException("二进制数据为空");
            }

            GatewayCollectRequest parsedRequest = binaryFrameParser.parseBinaryFrame(payload, headers);
            if (parsedRequest.getTimestamp() == null) {
                parsedRequest.setTimestamp(Instant.now());
            }

            log.info("二进制帧解析完成: protocolType={}, dataPoints={}",
                    parsedRequest.getProtocolType(), parsedRequest.getDataPoints().size());

            List<TimeSeriesData> processedData = dataPipeline.processBinary(payload, parsedRequest);

            long duration = System.currentTimeMillis() - startTime;
            log.info("二进制数据处理完成: gatewayId={}, 处理耗时={}ms, 写入数据点={}",
                    gatewayId, duration, processedData.size());

            influxDBService.writeGatewayLog(gatewayId, "INFO",
                    "二进制数据处理成功，写入 " + processedData.size() + " 条数据，耗时 " + duration + "ms");

            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("code", 200);
            response.put("message", "二进制数据接收并处理成功");
            response.put("timestamp", Instant.now().toString());
            response.put("gatewayId", gatewayId);
            response.put("processedCount", processedData.size());
            response.put("payloadSize", payload.length);
            response.put("protocolType", parsedRequest.getProtocolType());
            response.put("durationMs", duration);

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("二进制数据处理失败: gatewayId={}, error={}", gatewayId, e.getMessage(), e);

            influxDBService.writeGatewayLog(gatewayId, "ERROR",
                    "二进制数据处理失败: " + e.getMessage());

            throw e;
        }
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "iot-gateway");
        response.put("timestamp", Instant.now().toString());
        return ResponseEntity.ok(response);
    }
}
