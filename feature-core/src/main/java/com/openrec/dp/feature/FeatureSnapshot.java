package com.openrec.dp.feature;

import java.io.Serial;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

public class FeatureSnapshot implements Serializable {
    // Preserve the serialized form written by v0.2.6.
    @Serial
    private static final long serialVersionUID = 2719978195346141456L;

    private String entityType;
    private String entityId;
    private long asOfTime;
    private long sourceWatermark;
    private int catalogVersion;
    private String catalogSha256;
    private Map<String, Double> features = new LinkedHashMap<>();
    private Map<String, String> stringFeatures = new LinkedHashMap<>();
    /** Event-time histogram retained for request-time window decay in rank-engine. */
    private Map<Long, Long> recentEventTimeCounts = new LinkedHashMap<>();

    /** Aggregated time buckets for refresh-time window counts, sums and price means. */
    private Map<Long, Map<String, Double>> recentEventStats = new LinkedHashMap<>();

    public Map<Long, Map<String, Double>> getRecentEventStats() {
        return recentEventStats;
    }

    public void setRecentEventStats(Map<Long, Map<String, Double>> value) {
        recentEventStats = value;
    }

    public String redisKey() {
        return "feature:" + entityType + ":{" + entityId + "}";
    }

    public String getEntityType() {
        return entityType;
    }

    public void setEntityType(String value) {
        this.entityType = value;
    }

    public String getEntityId() {
        return entityId;
    }

    public void setEntityId(String value) {
        this.entityId = value;
    }

    public long getAsOfTime() {
        return asOfTime;
    }

    public void setAsOfTime(long value) {
        this.asOfTime = value;
    }

    public long getSourceWatermark() {
        return sourceWatermark;
    }

    public void setSourceWatermark(long value) {
        this.sourceWatermark = value;
    }

    public int getCatalogVersion() {
        return catalogVersion;
    }

    public void setCatalogVersion(int value) {
        this.catalogVersion = value;
    }

    public String getCatalogSha256() {
        return catalogSha256;
    }

    public void setCatalogSha256(String value) {
        this.catalogSha256 = value;
    }

    public Map<String, Double> getFeatures() {
        return features;
    }

    public void setFeatures(Map<String, Double> value) {
        this.features = value;
    }

    public Map<String, String> getStringFeatures() {
        return stringFeatures;
    }

    public void setStringFeatures(Map<String, String> value) {
        stringFeatures = value;
    }

    public Map<Long, Long> getRecentEventTimeCounts() {
        return recentEventTimeCounts;
    }

    public void setRecentEventTimeCounts(Map<Long, Long> value) {
        recentEventTimeCounts = value;
    }
}
