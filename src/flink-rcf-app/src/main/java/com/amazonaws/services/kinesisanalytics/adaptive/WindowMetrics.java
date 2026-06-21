/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import java.io.Serializable;

public class WindowMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    private long timestamp;
    private double throughputPerSec;
    private double latencyMs;
    private double driftRatio;
    private long recordCount;
    private long windowDurationMs;
    private int currentWindowSize;
    private int currentBatchSize;

    public WindowMetrics() {
        this.timestamp = System.currentTimeMillis();
    }

    public WindowMetrics(long timestamp, double throughputPerSec, double latencyMs,
                         double driftRatio, long recordCount, long windowDurationMs,
                         int currentWindowSize, int currentBatchSize) {
        this.timestamp = timestamp;
        this.throughputPerSec = throughputPerSec;
        this.latencyMs = latencyMs;
        this.driftRatio = driftRatio;
        this.recordCount = recordCount;
        this.windowDurationMs = windowDurationMs;
        this.currentWindowSize = currentWindowSize;
        this.currentBatchSize = currentBatchSize;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public double getThroughputPerSec() {
        return throughputPerSec;
    }

    public void setThroughputPerSec(double throughputPerSec) {
        this.throughputPerSec = throughputPerSec;
    }

    public double getLatencyMs() {
        return latencyMs;
    }

    public void setLatencyMs(double latencyMs) {
        this.latencyMs = latencyMs;
    }

    public double getDriftRatio() {
        return driftRatio;
    }

    public void setDriftRatio(double driftRatio) {
        this.driftRatio = driftRatio;
    }

    public long getRecordCount() {
        return recordCount;
    }

    public void setRecordCount(long recordCount) {
        this.recordCount = recordCount;
    }

    public long getWindowDurationMs() {
        return windowDurationMs;
    }

    public void setWindowDurationMs(long windowDurationMs) {
        this.windowDurationMs = windowDurationMs;
    }

    public int getCurrentWindowSize() {
        return currentWindowSize;
    }

    public void setCurrentWindowSize(int currentWindowSize) {
        this.currentWindowSize = currentWindowSize;
    }

    public int getCurrentBatchSize() {
        return currentBatchSize;
    }

    public void setCurrentBatchSize(int currentBatchSize) {
        this.currentBatchSize = currentBatchSize;
    }

    @Override
    public String toString() {
        return "WindowMetrics{" +
                "timestamp=" + timestamp +
                ", throughputPerSec=" + String.format("%.2f", throughputPerSec) +
                ", latencyMs=" + String.format("%.2f", latencyMs) +
                ", driftRatio=" + String.format("%.4f", driftRatio) +
                ", recordCount=" + recordCount +
                ", windowDurationMs=" + windowDurationMs +
                ", currentWindowSize=" + currentWindowSize +
                ", currentBatchSize=" + currentBatchSize +
                '}';
    }
}
