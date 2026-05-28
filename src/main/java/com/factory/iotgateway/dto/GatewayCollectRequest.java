package com.factory.iotgateway.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Data
public class GatewayCollectRequest {
    @NotBlank(message = "网关ID不能为空")
    private String gatewayId;

    @NotBlank(message = "协议类型不能为空")
    private String protocolType;

    private String pipelineId;

    private Instant timestamp;

    @NotNull(message = "数据点不能为空")
    private List<DataPoint> dataPoints;

    @Data
    public static class DataPoint {
        private String deviceId;
        private String deviceName;
        private String lineId;
        private String lineName;
        private Map<String, Object> values;
        private Instant timestamp;
    }
}
