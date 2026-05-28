package com.factory.iotgateway.filter;

import com.factory.iotgateway.dto.TimeSeriesData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingDeque;

@Slf4j
@Component
public class DataCleaningFilter {

    private static final double SPIKE_THRESHOLD = 0.5;
    private static final int HISTORY_SIZE = 3;
    private static final int MAX_CACHE_ENTRIES = 10000;

    private final Map<String, LinkedBlockingDeque<Double>> historyCache = new ConcurrentHashMap<>();

    private static final Set<String> MONITORED_FIELDS = new HashSet<>(Arrays.asList(
            "value", "temperature", "temp", "pressure", "press",
            "humidity", "humid", "flow", "current", "voltage"
    ));

    public List<TimeSeriesData> filter(List<TimeSeriesData> dataList) {
        List<TimeSeriesData> filteredData = new ArrayList<>();
        int filteredCount = 0;

        for (TimeSeriesData data : dataList) {
            if (isSpikeData(data)) {
                filteredCount++;
                log.info("过滤掉突变脏数据");
                log.warn("检测并过滤突变脏数据详情: measurement={}, tags={}, fields={}",
                        data.getMeasurement(), data.getTags(), data.getFields());
            } else {
                filteredData.add(data);
            }
        }

        if (filteredCount > 0) {
            log.info("数据清洗完成: 原始数据 {} 条, 过滤 {} 条, 保留 {} 条",
                    dataList.size(), filteredCount, filteredData.size());
        }

        if (historyCache.size() > MAX_CACHE_ENTRIES) {
            cleanOldCacheEntries();
        }

        return filteredData;
    }

    private boolean isSpikeData(TimeSeriesData data) {
        Map<String, Object> fields = data.getFields();
        if (fields == null || fields.isEmpty()) {
            return false;
        }

        String deviceKey = buildDeviceKey(data);

        for (Map.Entry<String, Object> field : fields.entrySet()) {
            String fieldName = field.getKey().toLowerCase();
            if (!MONITORED_FIELDS.contains(fieldName) && !isTemperatureOrPressureField(fieldName)) {
                continue;
            }

            Object value = field.getValue();
            if (!(value instanceof Number)) {
                continue;
            }

            double currentValue = ((Number) value).doubleValue();
            String cacheKey = deviceKey + ":" + fieldName;

            LinkedBlockingDeque<Double> history = historyCache.computeIfAbsent(
                    cacheKey, k -> new LinkedBlockingDeque<>(HISTORY_SIZE));

            if (history.size() < 2) {
                addToHistory(history, currentValue);
                return false;
            }

            if (isSpikePattern(history, currentValue)) {
                addToHistory(history, currentValue);
                return true;
            }

            addToHistory(history, currentValue);
        }

        return false;
    }

    private boolean isSpikePattern(Deque<Double> history, double currentValue) {
        List<Double> values = new ArrayList<>(history);
        double prevPrev = values.get(0);
        double prev = values.get(values.size() - 1);

        if (prevPrev == 0 || prev == 0 || currentValue == 0) {
            return false;
        }

        double change1 = Math.abs((currentValue - prev) / prev);
        double change2 = Math.abs((currentValue - prevPrev) / prevPrev);

        if (change1 > SPIKE_THRESHOLD && change2 > SPIKE_THRESHOLD) {
            double recoveryChange = Math.abs((prev - prevPrev) / prevPrev);
            if (recoveryChange < SPIKE_THRESHOLD * 0.5) {
                log.info("检测到突变模式: 前前值={}, 前值={}, 当前值={}, 变化率1={}%, 变化率2={}%",
                        prevPrev, prev, currentValue,
                        String.format("%.1f", change1 * 100),
                        String.format("%.1f", change2 * 100));
                return true;
            }
        }

        return false;
    }

    private void addToHistory(LinkedBlockingDeque<Double> history, double value) {
        if (history.remainingCapacity() == 0) {
            history.pollFirst();
        }
        history.offerLast(value);
    }

    private String buildDeviceKey(TimeSeriesData data) {
        Map<String, String> tags = data.getTags();
        if (tags == null) {
            return data.getMeasurement();
        }

        StringBuilder key = new StringBuilder(data.getMeasurement());
        String[] tagOrder = {"deviceId", "gatewayId", "lineId", "nodeId", "slaveId"};
        for (String tagName : tagOrder) {
            if (tags.containsKey(tagName)) {
                key.append(":").append(tags.get(tagName));
            }
        }
        return key.toString();
    }

    private boolean isTemperatureOrPressureField(String fieldName) {
        return fieldName.contains("temp") || fieldName.contains("temperature")
                || fieldName.contains("press") || fieldName.contains("pressure");
    }

    private void cleanOldCacheEntries() {
        Iterator<Map.Entry<String, LinkedBlockingDeque<Double>>> iterator = historyCache.entrySet().iterator();
        int removed = 0;
        while (iterator.hasNext() && historyCache.size() > MAX_CACHE_ENTRIES * 0.8) {
            iterator.next();
            iterator.remove();
            removed++;
        }
        log.info("清理历史缓存，移除 {} 条旧记录", removed);
    }

    public void clearHistory() {
        historyCache.clear();
        log.info("已清空所有历史数据缓存");
    }

    public int getCacheSize() {
        return historyCache.size();
    }
}
