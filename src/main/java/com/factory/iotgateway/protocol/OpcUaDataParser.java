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
public class OpcUaDataParser implements ProtocolParser {

    @Override
    public String getProtocolType() {
        return "OPC-UA";
    }

    @Override
    public List<TimeSeriesData> parse(Map<String, Object> rawData, Map<String, String> context) {
        List<TimeSeriesData> result = new ArrayList<>();

        try {
            OpcUaNodeData nodeData = convertToOpcUaData(rawData);
            Instant timestamp = context.containsKey("timestamp")
                    ? Instant.parse(context.get("timestamp"))
                    : Instant.now();

            Map<String, String> tags = new HashMap<>(context);
            tags.remove("timestamp");
            tags.put("nodeId", nodeData.getNodeId());
            tags.put("nodeName", nodeData.getNodeName());
            tags.put("namespaceIndex", nodeData.getNamespaceIndex());
            tags.put("identifierType", nodeData.getIdentifierType());
            tags.put("dataType", nodeData.getDataType());
            tags.put("protocol", "OPC-UA");

            if (nodeData.getStatusCode() != null && !nodeData.getStatusCode().isEmpty()) {
                tags.put("statusCode", nodeData.getStatusCode());
            }

            Map<String, Object> fields = new HashMap<>();
            fields.put("value", nodeData.getValue());
            fields.put("identifier", nodeData.getIdentifier());

            String measurement = "opcua_measure";
            if (context.containsKey("lineId")) {
                measurement = "line_" + context.get("lineId") + "_opcua";
            }

            TimeSeriesData data = TimeSeriesData.builder()
                    .measurement(measurement)
                    .tags(tags)
                    .fields(fields)
                    .timestamp(timestamp)
                    .build();

            result.add(data);
            log.debug("解析 OPC-UA 数据成功: nodeId={}, nodeName={}, value={}",
                    nodeData.getNodeId(), nodeData.getNodeName(), nodeData.getValue());
        } catch (Exception e) {
            log.error("解析 OPC-UA 数据失败: {}", e.getMessage(), e);
            throw new RuntimeException("OPC-UA 数据解析失败: " + e.getMessage(), e);
        }

        return result;
    }

    private OpcUaNodeData convertToOpcUaData(Map<String, Object> rawData) {
        OpcUaNodeData.OpcUaNodeDataBuilder builder = OpcUaNodeData.builder();

        if (rawData.get("nodeId") != null) {
            builder.nodeId(String.valueOf(rawData.get("nodeId")));
        }
        if (rawData.get("nodeName") != null) {
            builder.nodeName(String.valueOf(rawData.get("nodeName")));
        }
        if (rawData.get("namespaceIndex") != null) {
            builder.namespaceIndex(String.valueOf(rawData.get("namespaceIndex")));
        }
        if (rawData.get("identifierType") != null) {
            builder.identifierType(String.valueOf(rawData.get("identifierType")));
        }
        if (rawData.get("identifier") != null) {
            builder.identifier(String.valueOf(rawData.get("identifier")));
        }
        if (rawData.get("dataType") != null) {
            builder.dataType(String.valueOf(rawData.get("dataType")));
        }
        if (rawData.get("value") != null) {
            builder.value(rawData.get("value"));
        }
        if (rawData.get("statusCode") != null) {
            builder.statusCode(String.valueOf(rawData.get("statusCode")));
        }
        if (rawData.get("serverIndex") != null) {
            builder.serverIndex(String.valueOf(rawData.get("serverIndex")));
        }

        return builder.build();
    }
}
