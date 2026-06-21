/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AdaptiveController implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveController.class);

    private final AdaptiveStrategyConfig config;
    private final AdaptiveStrategyEngine strategyEngine;
    private final MetricsCollector metricsCollector;
    private final AdaptiveStateManager stateManager;
    private final ReplayVerifier replayVerifier;

    private volatile long lastEvaluationTime;
    private volatile int windowSize;
    private volatile int batchSize;

    public AdaptiveController(AdaptiveStrategyConfig config) {
        this.config = config;
        this.strategyEngine = new AdaptiveStrategyEngine(config);
        this.metricsCollector = new MetricsCollector(config);
        this.stateManager = new AdaptiveStateManager(config, strategyEngine, metricsCollector);
        this.replayVerifier = new ReplayVerifier();
        this.windowSize = config.getInitialWindowSize();
        this.batchSize = config.getInitialBatchSize();
        this.lastEvaluationTime = System.currentTimeMillis();
        logger.info("AdaptiveController initialized with initial windowSize={}, batchSize={}",
                windowSize, batchSize);
    }

    public static AdaptiveController fromParameterTool(ParameterTool parameter) {
        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();

        config.setEnabled(Boolean.parseBoolean(
                parameter.get("AdaptiveEnabled", "true")));
        config.setInitialWindowSize(Integer.parseInt(
                parameter.get("InitialWindowSize", "50")));
        config.setMinWindowSize(Integer.parseInt(
                parameter.get("MinWindowSize", "10")));
        config.setMaxWindowSize(Integer.parseInt(
                parameter.get("MaxWindowSize", "500")));
        config.setInitialBatchSize(Integer.parseInt(
                parameter.get("InitialBatchSize", "50")));
        config.setMinBatchSize(Integer.parseInt(
                parameter.get("MinBatchSize", "10")));
        config.setMaxBatchSize(Integer.parseInt(
                parameter.get("MaxBatchSize", "500")));
        config.setTargetThroughputPerSec(Double.parseDouble(
                parameter.get("TargetThroughputPerSec", "1000.0")));
        config.setTargetLatencyMs(Double.parseDouble(
                parameter.get("TargetLatencyMs", "500.0")));
        config.setMaxDriftRatio(Double.parseDouble(
                parameter.get("MaxDriftRatio", "0.1")));
        config.setEvaluationIntervalMs(Integer.parseInt(
                parameter.get("EvaluationIntervalMs", "10000")));
        config.setCooldownPeriodMs(Integer.parseInt(
                parameter.get("CooldownPeriodMs", "30000")));
        config.setHysteresisFactor(Double.parseDouble(
                parameter.get("HysteresisFactor", "0.2")));
        config.setMaxAdjustmentRatio(Double.parseDouble(
                parameter.get("MaxAdjustmentRatio", "0.3")));
        config.setEmaAlpha(Double.parseDouble(
                parameter.get("EmaAlpha", "0.3")));
        config.setMaxOscillationCount(Integer.parseInt(
                parameter.get("MaxOscillationCount", "3")));
        config.setOscillationWindowMs(Long.parseLong(
                parameter.get("OscillationWindowMs", "60000")));

        logger.info("AdaptiveController created from ParameterTool");
        return new AdaptiveController(config);
    }

    public synchronized AdaptiveStrategyEngine.AdjustmentResult evaluateAndAdjust() {
        long now = System.currentTimeMillis();
        lastEvaluationTime = now;

        WindowMetrics metrics = metricsCollector.evaluateAndReset();
        metrics.setCurrentWindowSize(windowSize);
        metrics.setCurrentBatchSize(batchSize);

        AdaptiveStrategyEngine.AdjustmentResult result = strategyEngine.evaluate(metrics);

        if (result.isAdjusted()) {
            this.windowSize = result.getNewWindowSize();
            this.batchSize = result.getNewBatchSize();
            metricsCollector.updateCurrentParams(windowSize, batchSize);
            stateManager.recordAdjustment(result);

            logger.info("Adaptive adjustment applied: window={}, batch={}, reason={}",
                    windowSize, batchSize, result.getReason());
        }

        return result;
    }

    public void recordArrival(long count) {
        metricsCollector.recordArrival(count);
    }

    public void recordArrival(long count, long eventTime) {
        metricsCollector.recordArrival(count, eventTime);
    }

    public boolean shouldEvaluate() {
        return System.currentTimeMillis() - lastEvaluationTime >= config.getEvaluationIntervalMs();
    }

    public int getWindowSize() {
        return windowSize;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public AdaptiveStrategyConfig getConfig() {
        return config;
    }

    public AdaptiveStrategyEngine getStrategyEngine() {
        return strategyEngine;
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public AdaptiveStateManager getStateManager() {
        return stateManager;
    }

    public ReplayVerifier getReplayVerifier() {
        return replayVerifier;
    }

    public synchronized Map<String, Object> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("enabled", config.isEnabled());
        status.put("windowSize", windowSize);
        status.put("batchSize", batchSize);
        status.put("emaThroughput", metricsCollector.getEmaThroughput());
        status.put("emaLatency", metricsCollector.getEmaLatency());
        status.put("emaDrift", metricsCollector.getEmaDrift());
        status.put("oscillationDetected", strategyEngine.isOscillationDetected());
        status.put("oscillationCount", strategyEngine.getOscillationCount());
        status.put("lastEvaluationTime", lastEvaluationTime);
        status.put("evaluationIntervalMs", config.getEvaluationIntervalMs());
        status.put("cooldownPeriodMs", config.getCooldownPeriodMs());
        status.put("targetThroughput", config.getTargetThroughputPerSec());
        status.put("targetLatency", config.getTargetLatencyMs());
        return status;
    }

    public synchronized void forceSetParameters(int newWindowSize, int newBatchSize) {
        strategyEngine.forceSetParameters(newWindowSize, newBatchSize);
        this.windowSize = strategyEngine.getCurrentWindowSize();
        this.batchSize = strategyEngine.getCurrentBatchSize();
        metricsCollector.updateCurrentParams(windowSize, batchSize);
        lastEvaluationTime = System.currentTimeMillis();
        logger.info("Parameters forced: windowSize={}, batchSize={}", windowSize, batchSize);
    }

    public synchronized void resetOscillationProtection() {
        strategyEngine.resetOscillationProtection();
        logger.info("Oscillation protection reset");
    }

    public synchronized void setEnabled(boolean enabled) {
        config.setEnabled(enabled);
        logger.info("Adaptive engine {}", enabled ? "enabled" : "disabled");
    }

    public synchronized AdaptiveStateManager.AdaptiveState snapshotState() {
        return stateManager.snapshotState();
    }

    public synchronized void restoreState(AdaptiveStateManager.AdaptiveState state) {
        stateManager.restoreState(state);
        this.windowSize = strategyEngine.getCurrentWindowSize();
        this.batchSize = strategyEngine.getCurrentBatchSize();
        metricsCollector.updateCurrentParams(windowSize, batchSize);
    }

    public List<AdaptiveStateManager.AdjustmentHistoryEntry> getAdjustmentHistory() {
        return stateManager.getHistory();
    }

    public ReplayVerifier.ReplayResult runReplay(List<WindowMetrics> metrics) {
        return replayVerifier.replay(config, metrics);
    }

    public ReplayVerifier.ReplayResult runReplayWithConfig(AdaptiveStrategyConfig testConfig,
                                                           List<WindowMetrics> metrics) {
        return replayVerifier.replay(testConfig, metrics);
    }
}
