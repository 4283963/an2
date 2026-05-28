package com.factory.iotgateway.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ModbusRegisterData {
    private String slaveId;
    private Integer registerAddress;
    private String registerType;
    private String functionCode;
    private List<Integer> rawValues;
    private String dataType;
    private Integer length;
    private String unit;
    private Double scale;
    private Double offset;
}
