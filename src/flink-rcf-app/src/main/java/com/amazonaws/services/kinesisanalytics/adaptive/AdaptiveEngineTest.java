/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class AdaptiveEngineTest {

    private static final Logger logger = LoggerFactory.getLogger(AdaptiveEngineTest.class);

    public static void main(String[] args) {
        logger.info("=== Starting Adaptive Engine Tests ===");

        testBasicAdjustment();
        testOscillationProtection();
        testCooldownPeriod();
        testHysteresis();
        testReplayVerification();
        testStateManagement();

        logger.info("=== All tests completed ===");
    }

    private static void testBasicAdjustment() {
        logger.info("\n--- Test: Basic Adjustment ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(2000.0);
        config.setTargetLatencyMs(500.0);
        config.setCooldownPeriodMs(0);
        config.setMaxAdjustmentRatio(0.5);
        config.setHysteresisFactor(0.0);

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);
        MetricsCollector collector = new MetricsCollector(config);

        WindowMetrics lowThroughputMetrics = new WindowMetrics(
                System.currentTimeMillis(),
                500.0,
                100.0,
                0.05,
                5000,
                10000,
                50,
                50
        );

        AdaptiveStrategyEngine.AdjustmentResult result = engine.evaluate(lowThroughputMetrics);
        logger.info("Low throughput adjustment: window {} -> {}, batch {} -> {}",
                result.getMetrics().getCurrentWindowSize(), result.getNewWindowSize(),
                result.getMetrics().getCurrentBatchSize(), result.getNewBatchSize());
        logger.info("Reason: {}", result.getReason());

        assert result.isAdjusted() : "Should adjust for low throughput";
        assert result.getNewWindowSize() > 50 : "Window size should increase";

        WindowMetrics highLatencyMetrics = new WindowMetrics(
                System.currentTimeMillis() + 1000,
                3000.0,
                800.0,
                0.15,
                30000,
                10000,
                75,
                75
        );

        result = engine.evaluate(highLatencyMetrics);
        logger.info("High latency adjustment: window {} -> {}, batch {} -> {}",
                result.getMetrics().getCurrentWindowSize(), result.getNewWindowSize(),
                result.getMetrics().getCurrentBatchSize(), result.getNewBatchSize());
        logger.info("Reason: {}", result.getReason());

        logger.info("Basic adjustment test: PASSED");
    }

    private static void testOscillationProtection() {
        logger.info("\n--- Test: Oscillation Protection ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(1000.0);
        config.setTargetLatencyMs(500.0);
        config.setCooldownPeriodMs(0);
        config.setMaxOscillationCount(3);
        config.setOscillationWindowMs(60000);
        config.setHysteresisFactor(0.0);
        config.setMaxAdjustmentRatio(0.5);

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);
        long baseTime = System.currentTimeMillis();

        int oscillationCount = 0;
        for (int i = 0; i < 10; i++) {
            boolean highThroughput = i % 2 == 0;
            WindowMetrics metrics = new WindowMetrics(
                    baseTime + i * 1000L,
                    highThroughput ? 2000.0 : 500.0,
                    highThroughput ? 200.0 : 200.0,
                    0.05,
                    highThroughput ? 20000 : 5000,
                    10000,
                    engine.getCurrentWindowSize(),
                    engine.getCurrentBatchSize()
            );

            AdaptiveStrategyEngine.AdjustmentResult result = engine.evaluate(metrics);
            if (result.isOscillationSuppressed()) {
                oscillationCount++;
                logger.info("Iteration {}: Oscillation suppressed, windowSize={}",
                        i, result.getNewWindowSize());
            } else {
                logger.info("Iteration {}: windowSize={} -> {} ({})",
                        i, metrics.getCurrentWindowSize(),
                        result.getNewWindowSize(), result.getWindowDirection());
            }
        }

        assert engine.isOscillationDetected() : "Oscillation should be detected";
        logger.info("Oscillation detected: {}", engine.isOscillationDetected());
        logger.info("Oscillation count: {}", engine.getOscillationCount());

        engine.resetOscillationProtection();
        assert !engine.isOscillationDetected() : "Oscillation should be reset";
        logger.info("After reset - oscillation detected: {}", engine.isOscillationDetected());

        logger.info("Oscillation protection test: PASSED");
    }

    private static void testCooldownPeriod() {
        logger.info("\n--- Test: Cooldown Period ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(2000.0);
        config.setTargetLatencyMs(500.0);
        config.setCooldownPeriodMs(5000);
        config.setHysteresisFactor(0.0);
        config.setMaxAdjustmentRatio(0.5);

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);

        WindowMetrics metrics1 = new WindowMetrics(
                System.currentTimeMillis(),
                500.0, 100.0, 0.05,
                5000, 10000, 50, 50
        );
        AdaptiveStrategyEngine.AdjustmentResult result1 = engine.evaluate(metrics1);
        logger.info("First adjustment: adjusted={}, windowSize={}",
                result1.isAdjusted(), result1.getNewWindowSize());

        WindowMetrics metrics2 = new WindowMetrics(
                System.currentTimeMillis() + 1000,
                400.0, 150.0, 0.06,
                4000, 10000,
                result1.getNewWindowSize(), 50
        );
        AdaptiveStrategyEngine.AdjustmentResult result2 = engine.evaluate(metrics2);
        logger.info("Second adjustment (in cooldown): adjusted={}, reason={}",
                result2.isAdjusted(), result2.getReason());

        assert result1.isAdjusted() : "First should adjust";
        assert !result2.isAdjusted() : "Second should not adjust (cooldown)";

        logger.info("Cooldown period test: PASSED");
    }

    private static void testHysteresis() {
        logger.info("\n--- Test: Hysteresis ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(1000.0);
        config.setTargetLatencyMs(500.0);
        config.setCooldownPeriodMs(0);
        config.setHysteresisFactor(0.2);
        config.setMaxAdjustmentRatio(0.5);

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);

        WindowMetrics nearTargetMetrics = new WindowMetrics(
                System.currentTimeMillis(),
                1050.0,
                480.0,
                0.05,
                10500,
                10000,
                50, 50
        );

        AdaptiveStrategyEngine.AdjustmentResult result = engine.evaluate(nearTargetMetrics);
        logger.info("Near target (within hysteresis): adjusted={}", result.isAdjusted());
        logger.info("Reason: {}", result.getReason());

        assert !result.isAdjusted() : "Should not adjust within hysteresis band";

        logger.info("Hysteresis test: PASSED");
    }

    private static void testReplayVerification() {
        logger.info("\n--- Test: Replay Verification ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(1000.0);
        config.setTargetLatencyMs(500.0);
        config.setCooldownPeriodMs(1000);
        config.setMaxAdjustmentRatio(0.3);
        config.setHysteresisFactor(0.1);

        ReplayVerifier verifier = new ReplayVerifier();

        List<WindowMetrics> syntheticMetrics = verifier.generateSyntheticMetrics(
                100, 1000.0, 300.0, 0.4
        );
        logger.info("Generated {} synthetic metrics", syntheticMetrics.size());

        ReplayVerifier.ReplayResult result = verifier.replay(config, syntheticMetrics);
        logger.info("Replay result:");
        logger.info("  Total adjustments: {}", result.getTotalAdjustments());
        logger.info("  Oscillation events: {}", result.getOscillationEvents());
        logger.info("  Avg window size: {}", String.format("%.2f", result.getAvgWindowSize()));
        logger.info("  Avg batch size: {}", String.format("%.2f", result.getAvgBatchSize()));
        logger.info("  Window changes: {}", result.getWindowSizeChanges());
        logger.info("  Final window size: {}", String.format("%.0f", result.getFinalWindowSize()));

        String report = verifier.generateReplayReport(result);
        logger.info("Report preview:\n{}", report.substring(0, Math.min(500, report.length())));

        assert result.getMetricsHistory().size() == 100 : "Should have 100 data points";

        logger.info("Replay verification test: PASSED");
    }

    private static void testStateManagement() {
        logger.info("\n--- Test: State Management ---");

        AdaptiveStrategyConfig config = new AdaptiveStrategyConfig();
        config.setInitialWindowSize(50);
        config.setInitialBatchSize(50);
        config.setTargetThroughputPerSec(1000.0);
        config.setCooldownPeriodMs(0);

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);
        MetricsCollector collector = new MetricsCollector(config);
        AdaptiveStateManager stateManager = new AdaptiveStateManager(config, engine, collector);

        for (int i = 0; i < 5; i++) {
            WindowMetrics metrics = new WindowMetrics(
                    System.currentTimeMillis() + i * 1000L,
                    800.0 + i * 50,
                    300.0,
                    0.05,
                    8000,
                    10000,
                    engine.getCurrentWindowSize(),
                    engine.getCurrentBatchSize()
            );

            AdaptiveStrategyEngine.AdjustmentResult result = engine.evaluate(metrics);
            if (result.isAdjusted()) {
                stateManager.recordAdjustment(result);
                logger.info("Adjustment {}: window={}, batch={}", i,
                        result.getNewWindowSize(), result.getNewBatchSize());
            }
        }

        AdaptiveStateManager.AdaptiveState state = stateManager.snapshotState();
        logger.info("Snapshot state: windowSize={}, batchSize={}, historySize={}",
                state.getCurrentWindowSize(),
                state.getCurrentBatchSize(),
                state.getAdjustmentHistory().size());

        AdaptiveStrategyEngine engine2 = new AdaptiveStrategyEngine(config);
        MetricsCollector collector2 = new MetricsCollector(config);
        AdaptiveStateManager stateManager2 = new AdaptiveStateManager(config, engine2, collector2);

        stateManager2.restoreState(state);
        logger.info("Restored state: windowSize={}, batchSize={}",
                engine2.getCurrentWindowSize(),
                engine2.getCurrentBatchSize());

        assert engine2.getCurrentWindowSize() == engine.getCurrentWindowSize()
                : "Restored window size should match";
        assert engine2.getCurrentBatchSize() == engine.getCurrentBatchSize()
                : "Restored batch size should match";

        List<AdaptiveStateManager.AdjustmentHistoryEntry> history = stateManager.getHistory();
        logger.info("History entries: {}", history.size());

        logger.info("State management test: PASSED");
    }
}
