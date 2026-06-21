/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;

public class AdaptiveStrategyEngine implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveStrategyEngine.class);

    public enum AdjustmentDirection {
        INCREASE, DECREASE, NONE
    }

    public static class AdjustmentResult implements Serializable {
        private static final long serialVersionUID = 1L;
        private final int newWindowSize;
        private final int newBatchSize;
        private final AdjustmentDirection windowDirection;
        private final AdjustmentDirection batchDirection;
        private final boolean adjusted;
        private final String reason;
        private final boolean oscillationSuppressed;
        private final WindowMetrics metrics;

        public AdjustmentResult(int newWindowSize, int newBatchSize,
                                AdjustmentDirection windowDirection,
                                AdjustmentDirection batchDirection,
                                boolean adjusted, String reason,
                                boolean oscillationSuppressed,
                                WindowMetrics metrics) {
            this.newWindowSize = newWindowSize;
            this.newBatchSize = newBatchSize;
            this.windowDirection = windowDirection;
            this.batchDirection = batchDirection;
            this.adjusted = adjusted;
            this.reason = reason;
            this.oscillationSuppressed = oscillationSuppressed;
            this.metrics = metrics;
        }

        public int getNewWindowSize() { return newWindowSize; }
        public int getNewBatchSize() { return newBatchSize; }
        public AdjustmentDirection getWindowDirection() { return windowDirection; }
        public AdjustmentDirection getBatchDirection() { return batchDirection; }
        public boolean isAdjusted() { return adjusted; }
        public String getReason() { return reason; }
        public boolean isOscillationSuppressed() { return oscillationSuppressed; }
        public WindowMetrics getMetrics() { return metrics; }

        @Override
        public String toString() {
            return "AdjustmentResult{" +
                    "newWindowSize=" + newWindowSize +
                    ", newBatchSize=" + newBatchSize +
                    ", windowDirection=" + windowDirection +
                    ", batchDirection=" + batchDirection +
                    ", adjusted=" + adjusted +
                    ", reason='" + reason + '\'' +
                    ", oscillationSuppressed=" + oscillationSuppressed +
                    '}';
        }
    }

    private final AdaptiveStrategyConfig config;

    private volatile int currentWindowSize;
    private volatile int currentBatchSize;

    private long lastAdjustmentTime = 0;
    private AdjustmentDirection lastWindowDirection = AdjustmentDirection.NONE;
    private AdjustmentDirection lastBatchDirection = AdjustmentDirection.NONE;

    private final Deque<AdjustmentRecord> adjustmentHistory = new LinkedList<>();

    private int oscillationCount = 0;
    private long oscillationStartTime = 0;
    private volatile boolean oscillationDetected = false;

    private double emaWindowSize;
    private double emaBatchSize;

    private static class AdjustmentRecord implements Serializable {
        private static final long serialVersionUID = 1L;
        final long timestamp;
        final AdjustmentDirection direction;
        final String paramType;

        AdjustmentRecord(long timestamp, AdjustmentDirection direction, String paramType) {
            this.timestamp = timestamp;
            this.direction = direction;
            this.paramType = paramType;
        }
    }

    public AdaptiveStrategyEngine(AdaptiveStrategyConfig config) {
        this.config = config;
        this.currentWindowSize = config.getInitialWindowSize();
        this.currentBatchSize = config.getInitialBatchSize();
        this.emaWindowSize = config.getInitialWindowSize();
        this.emaBatchSize = config.getInitialBatchSize();
    }

    public synchronized AdjustmentResult evaluate(WindowMetrics metrics) {
        if (!config.isEnabled()) {
            return new AdjustmentResult(currentWindowSize, currentBatchSize,
                    AdjustmentDirection.NONE, AdjustmentDirection.NONE,
                    false, "adaptive engine disabled", false, metrics);
        }

        long now = metrics.getTimestamp();

        if (now - lastAdjustmentTime < config.getCooldownPeriodMs()) {
            return new AdjustmentResult(currentWindowSize, currentBatchSize,
                    AdjustmentDirection.NONE, AdjustmentDirection.NONE,
                    false, "in cooldown period", false, metrics);
        }

        AdjustmentDirection windowDir = calculateWindowDirection(metrics);
        AdjustmentDirection batchDir = calculateBatchDirection(metrics);

        boolean windowOscillates = checkOscillation(windowDir, "window");
        boolean batchOscillates = checkOscillation(batchDir, "batch");
        boolean oscillationSuppressed = windowOscillates || batchOscillates;

        if (oscillationDetected) {
            logger.warn("Oscillation detected, suppressing adjustments. " +
                    "oscillationCount={}, windowSize={}, batchSize={}",
                    oscillationCount, currentWindowSize, currentBatchSize);
            return new AdjustmentResult(currentWindowSize, currentBatchSize,
                    AdjustmentDirection.NONE, AdjustmentDirection.NONE,
                    false, "oscillation protection active", true, metrics);
        }

        int targetWindowSize = calculateTargetWindowSize(metrics, windowDir);
        int targetBatchSize = calculateTargetBatchSize(metrics, batchDir);

        targetWindowSize = applySmoothing(targetWindowSize, emaWindowSize, "window");
        targetBatchSize = applySmoothing(targetBatchSize, emaBatchSize, "batch");

        targetWindowSize = clamp(targetWindowSize, config.getMinWindowSize(), config.getMaxWindowSize());
        targetBatchSize = clamp(targetBatchSize, config.getMinBatchSize(), config.getMaxBatchSize());

        boolean windowChanged = targetWindowSize != currentWindowSize;
        boolean batchChanged = targetBatchSize != currentBatchSize;

        if (!windowChanged && !batchChanged) {
            return new AdjustmentResult(currentWindowSize, currentBatchSize,
                    AdjustmentDirection.NONE, AdjustmentDirection.NONE,
                    false, "parameters within optimal range", false, metrics);
        }

        if (windowChanged) {
            recordAdjustment(now, windowDir, "window");
            lastWindowDirection = windowDir;
        }
        if (batchChanged) {
            recordAdjustment(now, batchDir, "batch");
            lastBatchDirection = batchDir;
        }

        currentWindowSize = targetWindowSize;
        currentBatchSize = targetBatchSize;
        lastAdjustmentTime = now;

        emaWindowSize = currentWindowSize;
        emaBatchSize = currentBatchSize;

        String reason = buildAdjustmentReason(metrics, windowDir, batchDir, windowChanged, batchChanged);

        logger.info("Adaptive adjustment: windowSize {} -> {}, batchSize {} -> {}. Reason: {}",
                metrics.getCurrentWindowSize(), currentWindowSize,
                metrics.getCurrentBatchSize(), currentBatchSize, reason);

        return new AdjustmentResult(currentWindowSize, currentBatchSize,
                windowDir, batchDir, true, reason, false, metrics);
    }

    private AdjustmentDirection calculateWindowDirection(WindowMetrics metrics) {
        double throughput = metrics.getThroughputPerSec();
        double latency = metrics.getLatencyMs();
        double drift = metrics.getDriftRatio();

        double targetThroughput = config.getTargetThroughputPerSec();
        double targetLatency = config.getTargetLatencyMs();
        double maxDrift = config.getMaxDriftRatio();
        double hysteresis = config.getHysteresisFactor();

        if (latency > targetLatency * (1 + hysteresis)) {
            return AdjustmentDirection.DECREASE;
        }

        if (throughput < targetThroughput * (1 - hysteresis) && drift < maxDrift) {
            return AdjustmentDirection.INCREASE;
        }

        if (throughput > targetThroughput * (1 + hysteresis) || drift > maxDrift * (1 + hysteresis)) {
            return AdjustmentDirection.DECREASE;
        }

        return AdjustmentDirection.NONE;
    }

    private AdjustmentDirection calculateBatchDirection(WindowMetrics metrics) {
        double throughput = metrics.getThroughputPerSec();
        double latency = metrics.getLatencyMs();

        double targetThroughput = config.getTargetThroughputPerSec();
        double targetLatency = config.getTargetLatencyMs();
        double hysteresis = config.getHysteresisFactor();

        if (latency > targetLatency * (1 + hysteresis)) {
            return AdjustmentDirection.DECREASE;
        }

        if (throughput > targetThroughput * (1 + hysteresis)) {
            return AdjustmentDirection.INCREASE;
        }

        if (throughput < targetThroughput * (1 - hysteresis)) {
            return AdjustmentDirection.DECREASE;
        }

        return AdjustmentDirection.NONE;
    }

    private int calculateTargetWindowSize(WindowMetrics metrics, AdjustmentDirection direction) {
        if (direction == AdjustmentDirection.NONE) {
            return currentWindowSize;
        }

        double throughput = metrics.getThroughputPerSec();
        double targetThroughput = config.getTargetThroughputPerSec();
        double maxAdjust = config.getMaxAdjustmentRatio();

        int baseSize = currentWindowSize;
        double ratio = 1.0;

        if (direction == AdjustmentDirection.INCREASE) {
            if (targetThroughput > 0) {
                ratio = targetThroughput / Math.max(throughput, 1.0);
            }
            ratio = Math.min(ratio, 1 + maxAdjust);
        } else if (direction == AdjustmentDirection.DECREASE) {
            if (throughput > 0) {
                ratio = targetThroughput / throughput;
            }
            ratio = Math.max(ratio, 1 - maxAdjust);
        }

        int targetSize = (int) Math.round(baseSize * ratio);
        return targetSize;
    }

    private int calculateTargetBatchSize(WindowMetrics metrics, AdjustmentDirection direction) {
        if (direction == AdjustmentDirection.NONE) {
            return currentBatchSize;
        }

        double throughput = metrics.getThroughputPerSec();
        double targetThroughput = config.getTargetThroughputPerSec();
        double maxAdjust = config.getMaxAdjustmentRatio();

        int baseSize = currentBatchSize;
        double ratio = 1.0;

        if (direction == AdjustmentDirection.INCREASE) {
            if (throughput > 0) {
                ratio = throughput / targetThroughput;
            }
            ratio = Math.min(ratio, 1 + maxAdjust);
        } else if (direction == AdjustmentDirection.DECREASE) {
            if (targetThroughput > 0) {
                ratio = targetThroughput / Math.max(throughput, 1.0);
            }
            ratio = Math.max(ratio, 1 - maxAdjust);
        }

        int targetSize = (int) Math.round(baseSize * ratio);
        return targetSize;
    }

    private int applySmoothing(int target, double emaValue, String paramName) {
        double alpha = config.getEmaAlpha();
        double newEma = emaValue * (1 - alpha) + target * alpha;
        return (int) Math.round(newEma);
    }

    private boolean checkOscillation(AdjustmentDirection direction, String paramType) {
        if (direction == AdjustmentDirection.NONE) {
            return false;
        }

        AdjustmentDirection lastDir = "window".equals(paramType)
                ? lastWindowDirection : lastBatchDirection;

        if (lastDir == AdjustmentDirection.NONE) {
            return false;
        }

        boolean directionChanged = lastDir != direction;

        if (!directionChanged) {
            return false;
        }

        long now = System.currentTimeMillis();
        if (oscillationStartTime == 0) {
            oscillationStartTime = now;
        }

        if (now - oscillationStartTime <= config.getOscillationWindowMs()) {
            oscillationCount++;
        } else {
            oscillationCount = 1;
            oscillationStartTime = now;
        }

        if (oscillationCount >= config.getMaxOscillationCount()) {
            oscillationDetected = true;
            logger.error("Oscillation detected for {}: {} direction changes in {}ms",
                    paramType, oscillationCount, config.getOscillationWindowMs());
            return true;
        }

        return false;
    }

    private void recordAdjustment(long timestamp, AdjustmentDirection direction, String paramType) {
        adjustmentHistory.addLast(new AdjustmentRecord(timestamp, direction, paramType));
        while (adjustmentHistory.size() > 100) {
            adjustmentHistory.removeFirst();
        }
    }

    private int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    private String buildAdjustmentReason(WindowMetrics metrics,
                                         AdjustmentDirection windowDir,
                                         AdjustmentDirection batchDir,
                                         boolean windowChanged,
                                         boolean batchChanged) {
        StringBuilder sb = new StringBuilder();
        if (windowChanged) {
            sb.append("window ").append(windowDir.name().toLowerCase());
            sb.append(" (throughput=").append(String.format("%.2f", metrics.getThroughputPerSec()));
            sb.append(", latency=").append(String.format("%.2f", metrics.getLatencyMs()));
            sb.append(", drift=").append(String.format("%.4f", metrics.getDriftRatio())).append(")");
        }
        if (batchChanged) {
            if (windowChanged) sb.append("; ");
            sb.append("batch ").append(batchDir.name().toLowerCase());
        }
        return sb.toString();
    }

    public synchronized void resetOscillationProtection() {
        oscillationDetected = false;
        oscillationCount = 0;
        oscillationStartTime = 0;
        logger.info("Oscillation protection reset");
    }

    public int getCurrentWindowSize() {
        return currentWindowSize;
    }

    public int getCurrentBatchSize() {
        return currentBatchSize;
    }

    public boolean isOscillationDetected() {
        return oscillationDetected;
    }

    public int getOscillationCount() {
        return oscillationCount;
    }

    public synchronized List<AdjustmentRecord> getAdjustmentHistory() {
        return new ArrayList<>(adjustmentHistory);
    }

    public synchronized void forceSetParameters(int windowSize, int batchSize) {
        this.currentWindowSize = clamp(windowSize, config.getMinWindowSize(), config.getMaxWindowSize());
        this.currentBatchSize = clamp(batchSize, config.getMinBatchSize(), config.getMaxBatchSize());
        this.emaWindowSize = this.currentWindowSize;
        this.emaBatchSize = this.currentBatchSize;
        this.lastAdjustmentTime = System.currentTimeMillis();
        logger.info("Parameters forced: windowSize={}, batchSize={}", currentWindowSize, currentBatchSize);
    }
}
