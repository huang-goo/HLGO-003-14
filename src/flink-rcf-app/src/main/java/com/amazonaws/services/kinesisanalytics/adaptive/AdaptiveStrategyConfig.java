/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import java.io.Serializable;

public class AdaptiveStrategyConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private boolean enabled = true;

    private int minWindowSize = 10;
    private int maxWindowSize = 500;
    private int initialWindowSize = 50;

    private int minBatchSize = 10;
    private int maxBatchSize = 500;
    private int initialBatchSize = 50;

    private double targetThroughputPerSec = 1000.0;
    private double targetLatencyMs = 500.0;
    private double maxDriftRatio = 0.1;

    private int evaluationIntervalMs = 10000;
    private int cooldownPeriodMs = 30000;

    private double hysteresisFactor = 0.2;
    private double maxAdjustmentRatio = 0.3;
    private double emaAlpha = 0.3;

    private int maxOscillationCount = 3;
    private long oscillationWindowMs = 60000;

    private boolean replayMode = false;
    private String replayHistoryPath = null;

    public AdaptiveStrategyConfig() {
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getMinWindowSize() {
        return minWindowSize;
    }

    public void setMinWindowSize(int minWindowSize) {
        this.minWindowSize = minWindowSize;
    }

    public int getMaxWindowSize() {
        return maxWindowSize;
    }

    public void setMaxWindowSize(int maxWindowSize) {
        this.maxWindowSize = maxWindowSize;
    }

    public int getInitialWindowSize() {
        return initialWindowSize;
    }

    public void setInitialWindowSize(int initialWindowSize) {
        this.initialWindowSize = initialWindowSize;
    }

    public int getMinBatchSize() {
        return minBatchSize;
    }

    public void setMinBatchSize(int minBatchSize) {
        this.minBatchSize = minBatchSize;
    }

    public int getMaxBatchSize() {
        return maxBatchSize;
    }

    public void setMaxBatchSize(int maxBatchSize) {
        this.maxBatchSize = maxBatchSize;
    }

    public int getInitialBatchSize() {
        return initialBatchSize;
    }

    public void setInitialBatchSize(int initialBatchSize) {
        this.initialBatchSize = initialBatchSize;
    }

    public double getTargetThroughputPerSec() {
        return targetThroughputPerSec;
    }

    public void setTargetThroughputPerSec(double targetThroughputPerSec) {
        this.targetThroughputPerSec = targetThroughputPerSec;
    }

    public double getTargetLatencyMs() {
        return targetLatencyMs;
    }

    public void setTargetLatencyMs(double targetLatencyMs) {
        this.targetLatencyMs = targetLatencyMs;
    }

    public double getMaxDriftRatio() {
        return maxDriftRatio;
    }

    public void setMaxDriftRatio(double maxDriftRatio) {
        this.maxDriftRatio = maxDriftRatio;
    }

    public int getEvaluationIntervalMs() {
        return evaluationIntervalMs;
    }

    public void setEvaluationIntervalMs(int evaluationIntervalMs) {
        this.evaluationIntervalMs = evaluationIntervalMs;
    }

    public int getCooldownPeriodMs() {
        return cooldownPeriodMs;
    }

    public void setCooldownPeriodMs(int cooldownPeriodMs) {
        this.cooldownPeriodMs = cooldownPeriodMs;
    }

    public double getHysteresisFactor() {
        return hysteresisFactor;
    }

    public void setHysteresisFactor(double hysteresisFactor) {
        this.hysteresisFactor = hysteresisFactor;
    }

    public double getMaxAdjustmentRatio() {
        return maxAdjustmentRatio;
    }

    public void setMaxAdjustmentRatio(double maxAdjustmentRatio) {
        this.maxAdjustmentRatio = maxAdjustmentRatio;
    }

    public double getEmaAlpha() {
        return emaAlpha;
    }

    public void setEmaAlpha(double emaAlpha) {
        this.emaAlpha = emaAlpha;
    }

    public int getMaxOscillationCount() {
        return maxOscillationCount;
    }

    public void setMaxOscillationCount(int maxOscillationCount) {
        this.maxOscillationCount = maxOscillationCount;
    }

    public long getOscillationWindowMs() {
        return oscillationWindowMs;
    }

    public void setOscillationWindowMs(long oscillationWindowMs) {
        this.oscillationWindowMs = oscillationWindowMs;
    }

    public boolean isReplayMode() {
        return replayMode;
    }

    public void setReplayMode(boolean replayMode) {
        this.replayMode = replayMode;
    }

    public String getReplayHistoryPath() {
        return replayHistoryPath;
    }

    public void setReplayHistoryPath(String replayHistoryPath) {
        this.replayHistoryPath = replayHistoryPath;
    }
}
