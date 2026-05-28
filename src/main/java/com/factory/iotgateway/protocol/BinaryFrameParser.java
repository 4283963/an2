package com.factory.iotgateway.protocol;

import com.factory.iotgateway.dto.ByteDataFrame;
import com.factory.iotgateway.dto.GatewayCollectRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
public class BinaryFrameParser {

    private static final int MODBUS_TCP_HEADER_LENGTH = 6;
    private static final int MODBUS_RTU_MIN_LENGTH = 5;
    private static final int OPCUA_HEADER_LENGTH = 8;

    public GatewayCollectRequest parseBinaryFrame(byte[] payload, Map<String, String> headers) {
        if (payload == null || payload.length == 0) {
            throw new IllegalArgumentException("二进制数据不能为空");
        }

        String protocolHint = headers.get("X-Protocol-Type");
        if (protocolHint == null || protocolHint.isEmpty()) {
            protocolHint = detectProtocol(payload);
        }

        ByteDataFrame frame = ByteDataFrame.builder()
                .rawData(payload)
                .offset(0)
                .length(payload.length)
                .protocolType(protocolHint.toUpperCase())
                .build();

        switch (frame.getProtocolType()) {
            case "MODBUS":
            case "MODBUS-TCP":
            case "MODBUS-RTU":
                return parseModbusFrame(frame, headers);
            case "OPC-UA":
            case "OPCUA":
                return parseOpcUaFrame(frame, headers);
            default:
                throw new IllegalArgumentException("无法识别的二进制协议类型: " + frame.getProtocolType());
        }
    }

    private String detectProtocol(byte[] payload) {
        if (payload.length >= MODBUS_RTU_MIN_LENGTH) {
            if (payload.length >= MODBUS_TCP_HEADER_LENGTH + 1) {
                int unitId = payload[6] & 0xFF;
                int functionCode = payload[7] & 0xFF;
                if (isValidModbusFunctionCode(functionCode) && unitId > 0) {
                    return "MODBUS-TCP";
                }
            }
            if (isValidModbusFunctionCode(payload[1] & 0xFF)) {
                return "MODBUS-RTU";
            }
        }
        if (payload.length >= OPCUA_HEADER_LENGTH) {
            int messageType = payload[0] & 0xFF;
            if (messageType == 'M' || messageType == 'H' || messageType == 'O' || messageType == 'C') {
                return "OPC-UA";
            }
        }
        throw new IllegalArgumentException("无法自动识别协议类型，请在请求头中指定 X-Protocol-Type");
    }

    private boolean isValidModbusFunctionCode(int code) {
        return (code >= 1 && code <= 6) || (code >= 15 && code <= 17) ||
                code == 20 || code == 21 || code == 43;
    }

    private GatewayCollectRequest parseModbusFrame(ByteDataFrame frame, Map<String, String> headers) {
        log.debug("解析 Modbus 二进制帧, 长度={}, 类型={}", frame.size(), frame.getProtocolType());

        GatewayCollectRequest request = new GatewayCollectRequest();
        request.setGatewayId(headers.getOrDefault("X-Gateway-Id", "GATEWAY-BIN"));
        request.setProtocolType("MODBUS");
        request.setPipelineId(headers.get("X-Pipeline-Id"));

        List<GatewayCollectRequest.DataPoint> dataPoints = new ArrayList<>();
        int offset = 0;

        while (offset < frame.size()) {
            try {
                Map<String, Object> values = new HashMap<>();
                int dataPointStart = offset;
                int slaveId;
                int functionCode;
                int dataLength;

                if (frame.getProtocolType().contains("TCP")) {
                    frame.checkBounds(offset, MODBUS_TCP_HEADER_LENGTH + 2);
                    int transactionId = frame.getUShort(offset);
                    int protocolId = frame.getUShort(offset + 2);
                    int lengthField = frame.getUShort(offset + 4);
                    frame.checkBounds(offset + MODBUS_TCP_HEADER_LENGTH, lengthField);

                    slaveId = frame.getByte(offset + 6);
                    functionCode = frame.getByte(offset + 7);
                    dataLength = lengthField;

                    values.put("transactionId", transactionId);
                    values.put("protocolId", protocolId);
                    values.put("mbapLength", lengthField);
                    offset += MODBUS_TCP_HEADER_LENGTH;
                } else {
                    frame.checkBounds(offset, 2);
                    slaveId = frame.getByte(offset);
                    functionCode = frame.getByte(offset + 1);
                    dataLength = estimateRtuDataLength(frame, offset + 2, functionCode);
                    offset += 2;
                }

                values.put("slaveId", String.valueOf(slaveId));
                values.put("functionCode", String.format("%02X", functionCode));
                values.put("registerType", mapFunctionCodeToRegisterType(functionCode));

                if ((functionCode & 0x80) != 0) {
                    frame.checkBounds(offset, 1);
                    int exceptionCode = frame.getByte(offset);
                    values.put("exceptionCode", exceptionCode);
                    values.put("isException", true);
                    offset += 1;
                } else {
                    parseModbusDataValues(frame, offset, functionCode, values);
                    offset += dataLength - 2;
                }

                GatewayCollectRequest.DataPoint dataPoint = new GatewayCollectRequest.DataPoint();
                dataPoint.setDeviceId("DEVICE-" + slaveId);
                dataPoint.setValues(values);
                dataPoint.setLineId(headers.get("X-Line-Id"));
                dataPoint.setLineName(headers.get("X-Line-Name"));
                dataPoints.add(dataPoint);

                log.debug("解析 Modbus 数据点成功: slaveId={}, functionCode={}, offset={}",
                        slaveId, functionCode, dataPointStart);

                if (!frame.getProtocolType().contains("TCP")) {
                    offset += 2;
                }

            } catch (IndexOutOfBoundsException e) {
                log.error("Modbus 帧解析时发生边界越界: offset={}, frameLength={}, error={}",
                        offset, frame.size(), e.getMessage());
                throw new IllegalArgumentException("Modbus 帧格式错误或不完整: " + e.getMessage(), e);
            }
        }

        request.setDataPoints(dataPoints);
        return request;
    }

    private int estimateRtuDataLength(ByteDataFrame frame, int offset, int functionCode) {
        if (functionCode == 3 || functionCode == 4 || functionCode == 2) {
            frame.checkBounds(offset, 1);
            return 1 + frame.getByte(offset) + 2;
        }
        return Math.min(frame.size() - offset + 2, 256);
    }

    private void parseModbusDataValues(ByteDataFrame frame, int offset, int functionCode,
                                       Map<String, Object> values) {
        List<Integer> rawValues = new ArrayList<>();

        switch (functionCode) {
            case 3:
            case 4:
                frame.checkBounds(offset, 1);
                int byteCount = frame.getByte(offset);
                int registerCount = byteCount / 2;
                values.put("length", registerCount);
                offset += 1;

                for (int i = 0; i < registerCount; i++) {
                    int registerValue = frame.getUShort(offset + i * 2);
                    rawValues.add(registerValue);
                }
                values.put("registerAddress", 0);
                values.put("dataType", "UINT16");
                break;

            case 1:
            case 2:
                frame.checkBounds(offset, 1);
                int coilByteCount = frame.getByte(offset);
                offset += 1;
                for (int i = 0; i < coilByteCount; i++) {
                    int coilByte = frame.getByte(offset + i);
                    for (int bit = 0; bit < 8; bit++) {
                        rawValues.add((coilByte >> bit) & 0x01);
                    }
                }
                values.put("dataType", "BOOLEAN");
                break;

            case 5:
            case 6:
                frame.checkBounds(offset, 4);
                int regAddress = frame.getUShort(offset);
                int regValue = frame.getUShort(offset + 2);
                rawValues.add(regValue);
                values.put("registerAddress", regAddress);
                values.put("length", 1);
                values.put("dataType", "UINT16");
                break;

            case 15:
            case 16:
                frame.checkBounds(offset, 4);
                int multiAddress = frame.getUShort(offset);
                int multiCount = frame.getUShort(offset + 2);
                values.put("registerAddress", multiAddress);
                values.put("length", multiCount);
                values.put("dataType", "UINT16");
                for (int i = 0; i < multiCount; i++) {
                    rawValues.add(frame.getUShort(offset + 4 + i * 2));
                }
                break;

            default:
                for (int i = 0; i < frame.size() - offset - 2; i += 2) {
                    if (offset + i + 2 <= frame.size()) {
                        rawValues.add(frame.getUShort(offset + i));
                    }
                }
        }

        values.put("rawValues", rawValues);
    }

    private String mapFunctionCodeToRegisterType(int functionCode) {
        switch (functionCode) {
            case 1: return "COIL";
            case 2: return "INPUT";
            case 3: return "HOLDING";
            case 4: return "INPUT_REGISTER";
            case 5: return "COIL";
            case 6: return "HOLDING";
            case 15: return "COIL";
            case 16: return "HOLDING";
            default: return "UNKNOWN";
        }
    }

    private GatewayCollectRequest parseOpcUaFrame(ByteDataFrame frame, Map<String, String> headers) {
        log.debug("解析 OPC-UA 二进制帧, 长度={}", frame.size());

        GatewayCollectRequest request = new GatewayCollectRequest();
        request.setGatewayId(headers.getOrDefault("X-Gateway-Id", "GATEWAY-BIN-OPCUA"));
        request.setProtocolType("OPC-UA");
        request.setPipelineId(headers.get("X-Pipeline-Id"));

        List<GatewayCollectRequest.DataPoint> dataPoints = new ArrayList<>();

        try {
            frame.checkBounds(0, OPCUA_HEADER_LENGTH);
            char messageType = (char) frame.getByte(0);
            char chunkType = (char) frame.getByte(1);
            long messageSize = frame.getUInt(4);

            if (messageSize != frame.size()) {
                log.warn("OPC-UA 消息大小不匹配: headerSize={}, actualSize={}", messageSize, frame.size());
            }

            Map<String, Object> values = new HashMap<>();
            values.put("messageType", String.valueOf(messageType));
            values.put("chunkType", String.valueOf(chunkType));
            values.put("messageSize", messageSize);
            values.put("dataType", "BINARY");

            if (frame.size() > OPCUA_HEADER_LENGTH + 4) {
                long nodeIdType = frame.getUInt(OPCUA_HEADER_LENGTH);
                values.put("nodeIdType", nodeIdType);
                values.put("identifierType", "NUMERIC");

                if (frame.size() > OPCUA_HEADER_LENGTH + 8) {
                    long nodeIdentifier = frame.getUInt(OPCUA_HEADER_LENGTH + 4);
                    values.put("nodeId", "ns=0;i=" + nodeIdentifier);
                    values.put("identifier", String.valueOf(nodeIdentifier));
                    values.put("namespaceIndex", "0");
                }

                int valueOffset = OPCUA_HEADER_LENGTH + 12;
                if (frame.size() > valueOffset + 4) {
                    int valueEncoding = frame.getByte(valueOffset);
                    Object decodedValue = decodeOpcUaVariant(frame, valueOffset + 1, valueEncoding);
                    values.put("value", decodedValue);
                    values.put("dataType", mapOpcUaDataType(valueEncoding));
                }
            }

            List<Integer> rawBytes = new ArrayList<>();
            for (int i = 0; i < frame.size(); i++) {
                rawBytes.add(frame.getByte(i));
            }
            values.put("rawBytes", rawBytes);
            values.put("nodeName", "BinaryNode-" + messageType);

            GatewayCollectRequest.DataPoint dataPoint = new GatewayCollectRequest.DataPoint();
            dataPoint.setDeviceId("OPCUA-SERVER-" + messageType);
            dataPoint.setValues(values);
            dataPoint.setLineId(headers.get("X-Line-Id"));
            dataPoint.setLineName(headers.get("X-Line-Name"));
            dataPoints.add(dataPoint);

        } catch (IndexOutOfBoundsException e) {
            log.error("OPC-UA 帧解析时发生边界越界: frameLength={}, error={}", frame.size(), e.getMessage());
            throw new IllegalArgumentException("OPC-UA 帧格式错误或不完整: " + e.getMessage(), e);
        }

        request.setDataPoints(dataPoints);
        return request;
    }

    private Object decodeOpcUaVariant(ByteDataFrame frame, int offset, int encoding) {
        try {
            switch (encoding) {
                case 1:
                    frame.checkBounds(offset, 1);
                    return frame.getByte(offset) != 0;
                case 2:
                    frame.checkBounds(offset, 1);
                    return (byte) frame.getByte(offset);
                case 3:
                    frame.checkBounds(offset, 2);
                    return (short) frame.getUShortLE(offset);
                case 4:
                case 5:
                    frame.checkBounds(offset, 2);
                    return frame.getUShortLE(offset);
                case 6:
                case 7:
                    frame.checkBounds(offset, 4);
                    return frame.getInt(offset);
                case 8:
                case 9:
                    frame.checkBounds(offset, 4);
                    return frame.getUInt(offset);
                case 10:
                    frame.checkBounds(offset, 4);
                    return frame.getFloat(offset);
                case 11:
                    frame.checkBounds(offset, 8);
                    return frame.getDouble(offset);
                default:
                    int remaining = Math.min(16, frame.size() - offset);
                    List<Integer> bytes = new ArrayList<>();
                    for (int i = 0; i < remaining; i++) {
                        bytes.add(frame.getByte(offset + i));
                    }
                    return bytes;
            }
        } catch (IndexOutOfBoundsException e) {
            log.warn("OPC-UA Variant 解码越界: encoding={}, offset={}, frameLength={}",
                    encoding, offset, frame.size());
            return null;
        }
    }

    private String mapOpcUaDataType(int encoding) {
        switch (encoding) {
            case 1: return "BOOLEAN";
            case 2: return "BYTE";
            case 3: return "INT16";
            case 4: return "UINT16";
            case 5: return "UINT16";
            case 6: return "INT32";
            case 7: return "UINT32";
            case 8: return "UINT32";
            case 10: return "FLOAT";
            case 11: return "DOUBLE";
            default: return "BINARY";
        }
    }
}
