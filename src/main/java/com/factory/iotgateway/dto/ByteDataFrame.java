package com.factory.iotgateway.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ByteDataFrame {
    private byte[] rawData;
    private int offset;
    private int length;
    private String protocolType;

    public int getByte(int index) {
        checkBounds(index, 1);
        return rawData[offset + index] & 0xFF;
    }

    public int getUShort(int index) {
        checkBounds(index, 2);
        int high = rawData[offset + index] & 0xFF;
        int low = rawData[offset + index + 1] & 0xFF;
        return (high << 8) | low;
    }

    public int getUShortLE(int index) {
        checkBounds(index, 2);
        int low = rawData[offset + index] & 0xFF;
        int high = rawData[offset + index + 1] & 0xFF;
        return (high << 8) | low;
    }

    public int getInt(int index) {
        checkBounds(index, 4);
        return ((rawData[offset + index] & 0xFF) << 24) |
                ((rawData[offset + index + 1] & 0xFF) << 16) |
                ((rawData[offset + index + 2] & 0xFF) << 8) |
                (rawData[offset + index + 3] & 0xFF);
    }

    public long getUInt(int index) {
        checkBounds(index, 4);
        return ((long) (rawData[offset + index] & 0xFF) << 24) |
                ((long) (rawData[offset + index + 1] & 0xFF) << 16) |
                ((long) (rawData[offset + index + 2] & 0xFF) << 8) |
                ((long) rawData[offset + index + 3] & 0xFF);
    }

    public float getFloat(int index) {
        checkBounds(index, 4);
        int bits = getInt(index);
        return Float.intBitsToFloat(bits);
    }

    public double getDouble(int index) {
        checkBounds(index, 8);
        long bits = ((long) (rawData[offset + index] & 0xFF) << 56) |
                ((long) (rawData[offset + index + 1] & 0xFF) << 48) |
                ((long) (rawData[offset + index + 2] & 0xFF) << 40) |
                ((long) (rawData[offset + index + 3] & 0xFF) << 32) |
                ((long) (rawData[offset + index + 4] & 0xFF) << 24) |
                ((long) (rawData[offset + index + 5] & 0xFF) << 16) |
                ((long) (rawData[offset + index + 6] & 0xFF) << 8) |
                ((long) rawData[offset + index + 7] & 0xFF);
        return Double.longBitsToDouble(bits);
    }

    public byte[] getBytes(int index, int len) {
        checkBounds(index, len);
        byte[] result = new byte[len];
        System.arraycopy(rawData, offset + index, result, 0, len);
        return result;
    }

    public void checkBounds(int index, int len) {
        if (index < 0 || index + len > length) {
            throw new IndexOutOfBoundsException(
                    String.format("字节流边界越界: offset=%d, index=%d, length=%d, frameLength=%d",
                            offset, index, len, length));
        }
        if (offset + index + len > rawData.length) {
            throw new IndexOutOfBoundsException(
                    String.format("原始字节数组越界: rawLength=%d, accessEnd=%d",
                            rawData.length, offset + index + len));
        }
    }

    public int size() {
        return length;
    }
}
