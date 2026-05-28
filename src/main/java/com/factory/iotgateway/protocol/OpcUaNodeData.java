package com.factory.iotgateway.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OpcUaNodeData {
    private String nodeId;
    private String nodeName;
    private String namespaceIndex;
    private String identifierType;
    private String identifier;
    private String dataType;
    private Object value;
    private String statusCode;
    private String serverIndex;
}
