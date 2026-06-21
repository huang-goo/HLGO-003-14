/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class AdaptiveStateManager implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveStateManager.class);

    public static class AdaptiveState implements Serializable {
        private static final long serialVersionUID = 1L;

        private int version = 2;
        private long timestamp;
        private int currentWindowSize;
        private int currentBatchSize;
        private double emaThroughput;
        private double emaLatency;
        private double emaDrift;
        private boolean oscillationDetected;
        private int oscillationCount;
        private long oscillationStartTime;
        private long lastAdjustmentTime;
        private String lastWindowDirection;
        private String lastBatchDirection;
        private List<AdjustmentHistoryEntry> adjustmentHistory;
        private AdaptiveStrategyConfig config;

        public AdaptiveState() {
            this.timestamp = System.currentTimeMillis();
            this.adjustmentHistory = new ArrayList<>();
        }

        public int getVersion() { return version; }
        public void setVersion(int version) { this.version = version; }
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
        public int getCurrentWindowSize() { return currentWindowSize; }
        public void setCurrentWindowSize(int currentWindowSize) { this.currentWindowSize = currentWindowSize; }
        public int getCurrentBatchSize() { return currentBatchSize; }
        public void setCurrentBatchSize(int currentBatchSize) { this.currentBatchSize = currentBatchSize; }
        public double getEmaThroughput() { return emaThroughput; }
        public void setEmaThroughput(double emaThroughput) { this.emaThroughput = emaThroughput; }
        public double getEmaLatency() { return emaLatency; }
        public void setEmaLatency(double emaLatency) { this.emaLatency = emaLatency; }
        public double getEmaDrift() { return emaDrift; }
        public void setEmaDrift(double emaDrift) { this.emaDrift = emaDrift; }
        public boolean isOscillationDetected() { return oscillationDetected; }
        public void setOscillationDetected(boolean oscillationDetected) { this.oscillationDetected = oscillationDetected; }
        public int getOscillationCount() { return oscillationCount; }
        public void setOscillationCount(int oscillationCount) { this.oscillationCount = oscillationCount; }
        public long getOscillationStartTime() { return oscillationStartTime; }
        public void setOscillationStartTime(long oscillationStartTime) { this.oscillationStartTime = oscillationStartTime; }
        public long getLastAdjustmentTime() { return lastAdjustmentTime; }
        public void setLastAdjustmentTime(long lastAdjustmentTime) { this.lastAdjustmentTime = lastAdjustmentTime; }
        public String getLastWindowDirection() { return lastWindowDirection; }
        public void setLastWindowDirection(String lastWindowDirection) { this.lastWindowDirection = lastWindowDirection; }
        public String getLastBatchDirection() { return lastBatchDirection; }
        public void setLastBatchDirection(String lastBatchDirection) { this.lastBatchDirection = lastBatchDirection; }
        public List<AdjustmentHistoryEntry> getAdjustmentHistory() { return adjustmentHistory; }
        public void setAdjustmentHistory(List<AdjustmentHistoryEntry> history) { this.adjustmentHistory = history; }
        public AdaptiveStrategyConfig getConfig() { return config; }
        public void setConfig(AdaptiveStrategyConfig config) { this.config = config; }
    }

    public static class AdjustmentHistoryEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        private long timestamp;
        private int oldWindowSize;
        private int newWindowSize;
        private int oldBatchSize;
        private int newBatchSize;
        private String reason;
        private double throughput;
        private double latency;
        private double drift;

        public AdjustmentHistoryEntry() {
        }

        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
        public int getOldWindowSize() { return oldWindowSize; }
        public void setOldWindowSize(int oldWindowSize) { this.oldWindowSize = oldWindowSize; }
        public int getNewWindowSize() { return newWindowSize; }
        public void setNewWindowSize(int newWindowSize) { this.newWindowSize = newWindowSize; }
        public int getOldBatchSize() { return oldBatchSize; }
        public void setOldBatchSize(int oldBatchSize) { this.oldBatchSize = oldBatchSize; }
        public int getNewBatchSize() { return newBatchSize; }
        public void setNewBatchSize(int newBatchSize) { this.newBatchSize = newBatchSize; }
        public String getReason() { return reason; }
        public void setReason(String reason) { this.reason = reason; }
        public double getThroughput() { return throughput; }
        public void setThroughput(double throughput) { this.throughput = throughput; }
        public double getLatency() { return latency; }
        public void setLatency(double latency) { this.latency = latency; }
        public double getDrift() { return drift; }
        public void setDrift(double drift) { this.drift = drift; }
    }

    private final AdaptiveStrategyConfig config;
    private final AdaptiveStrategyEngine engine;
    private final MetricsCollector metricsCollector;
    private final List<AdjustmentHistoryEntry> history;
    private static final int MAX_HISTORY_SIZE = 1000;

    public AdaptiveStateManager(AdaptiveStrategyConfig config,
                                AdaptiveStrategyEngine engine,
                                MetricsCollector metricsCollector) {
        this.config = config;
        this.engine = engine;
        this.metricsCollector = metricsCollector;
        this.history = new ArrayList<>();
    }

    public synchronized AdaptiveState snapshotState() {
        AdaptiveState state = new AdaptiveState();
        state.setTimestamp(System.currentTimeMillis());
        state.setCurrentWindowSize(engine.getCurrentWindowSize());
        state.setCurrentBatchSize(engine.getCurrentBatchSize());
        state.setEmaThroughput(metricsCollector.getEmaThroughput());
        state.setEmaLatency(metricsCollector.getEmaLatency());
        state.setEmaDrift(metricsCollector.getEmaDrift());
        state.setOscillationDetected(engine.isOscillationDetected());
        state.setOscillationCount(engine.getOscillationCount());
        state.setConfig(config);
        state.setAdjustmentHistory(new ArrayList<>(history));
        return state;
    }

    public synchronized void restoreState(AdaptiveState state) {
        if (state == null) {
            logger.warn("Cannot restore from null state");
            return;
        }

        logger.info("Restoring adaptive state from version {}", state.getVersion());

        migrateStateIfNeeded(state);

        engine.forceSetParameters(state.getCurrentWindowSize(), state.getCurrentBatchSize());

        if (state.isOscillationDetected()) {
            if (state.getOscillationStartTime() > 0) {
                long elapsed = System.currentTimeMillis() - state.getOscillationStartTime();
                if (elapsed < config.getOscillationWindowMs()) {
                    logger.warn("Restoring oscillation state: count={}", state.getOscillationCount());
                    engine.resetOscillationProtection();
                }
            }
        }

        if (state.getAdjustmentHistory() != null) {
            history.clear();
            history.addAll(state.getAdjustmentHistory());
        }

        logger.info("State restored: windowSize={}, batchSize={}",
                engine.getCurrentWindowSize(), engine.getCurrentBatchSize());
    }

    private void migrateStateIfNeeded(AdaptiveState state) {
        int currentVersion = 2;
        if (state.getVersion() < currentVersion) {
            logger.info("Migrating state from version {} to {}", state.getVersion(), currentVersion);

            if (state.getVersion() < 2) {
                if (state.getConfig() == null) {
                    state.setConfig(config);
                }
                if (state.getAdjustmentHistory() == null) {
                    state.setAdjustmentHistory(new ArrayList<>());
                }
            }

            state.setVersion(currentVersion);
            logger.info("State migration complete, new version: {}", state.getVersion());
        }
    }

    public synchronized void recordAdjustment(AdaptiveStrategyEngine.AdjustmentResult result) {
        if (!result.isAdjusted()) {
            return;
        }

        AdjustmentHistoryEntry entry = new AdjustmentHistoryEntry();
        entry.setTimestamp(result.getMetrics().getTimestamp());
        entry.setOldWindowSize(result.getMetrics().getCurrentWindowSize());
        entry.setNewWindowSize(result.getNewWindowSize());
        entry.setOldBatchSize(result.getMetrics().getCurrentBatchSize());
        entry.setNewBatchSize(result.getNewBatchSize());
        entry.setReason(result.getReason());
        entry.setThroughput(result.getMetrics().getThroughputPerSec());
        entry.setLatency(result.getMetrics().getLatencyMs());
        entry.setDrift(result.getMetrics().getDriftRatio());

        history.add(entry);
        while (history.size() > MAX_HISTORY_SIZE) {
            history.remove(0);
        }
    }

    public synchronized List<AdjustmentHistoryEntry> getHistory() {
        return new ArrayList<>(history);
    }

    public synchronized List<AdjustmentHistoryEntry> getHistory(long startTime, long endTime) {
        List<AdjustmentHistoryEntry> result = new ArrayList<>();
        for (AdjustmentHistoryEntry entry : history) {
            if (entry.getTimestamp() >= startTime && entry.getTimestamp() <= endTime) {
                result.add(entry);
            }
        }
        return result;
    }

    public synchronized void clearHistory() {
        history.clear();
    }

    public AdaptiveStrategyConfig getConfig() {
        return config;
    }
}
