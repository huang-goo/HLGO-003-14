/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

public class ReplayVerifier {

    private static final Logger logger = LoggerFactory.getLogger(ReplayVerifier.class);

    public static class ReplayResult {
        private final List<WindowMetrics> metricsHistory;
        private final List<AdaptiveStrategyEngine.AdjustmentResult> adjustmentResults;
        private final int totalAdjustments;
        private final int oscillationEvents;
        private final double avgWindowSize;
        private final double avgBatchSize;
        private final int windowSizeChanges;
        private final int batchSizeChanges;
        private final double finalWindowSize;
        private final double finalBatchSize;

        public ReplayResult(List<WindowMetrics> metricsHistory,
                            List<AdaptiveStrategyEngine.AdjustmentResult> adjustmentResults,
                            int totalAdjustments, int oscillationEvents,
                            double avgWindowSize, double avgBatchSize,
                            int windowSizeChanges, int batchSizeChanges,
                            double finalWindowSize, double finalBatchSize) {
            this.metricsHistory = metricsHistory;
            this.adjustmentResults = adjustmentResults;
            this.totalAdjustments = totalAdjustments;
            this.oscillationEvents = oscillationEvents;
            this.avgWindowSize = avgWindowSize;
            this.avgBatchSize = avgBatchSize;
            this.windowSizeChanges = windowSizeChanges;
            this.batchSizeChanges = batchSizeChanges;
            this.finalWindowSize = finalWindowSize;
            this.finalBatchSize = finalBatchSize;
        }

        public List<WindowMetrics> getMetricsHistory() { return metricsHistory; }
        public List<AdaptiveStrategyEngine.AdjustmentResult> getAdjustmentResults() { return adjustmentResults; }
        public int getTotalAdjustments() { return totalAdjustments; }
        public int getOscillationEvents() { return oscillationEvents; }
        public double getAvgWindowSize() { return avgWindowSize; }
        public double getAvgBatchSize() { return avgBatchSize; }
        public int getWindowSizeChanges() { return windowSizeChanges; }
        public int getBatchSizeChanges() { return batchSizeChanges; }
        public double getFinalWindowSize() { return finalWindowSize; }
        public double getFinalBatchSize() { return finalBatchSize; }

        @Override
        public String toString() {
            return "ReplayResult{" +
                    "totalAdjustments=" + totalAdjustments +
                    ", oscillationEvents=" + oscillationEvents +
                    ", avgWindowSize=" + String.format("%.2f", avgWindowSize) +
                    ", avgBatchSize=" + String.format("%.2f", avgBatchSize) +
                    ", windowSizeChanges=" + windowSizeChanges +
                    ", batchSizeChanges=" + batchSizeChanges +
                    ", finalWindowSize=" + finalWindowSize +
                    ", finalBatchSize=" + finalBatchSize +
                    '}';
        }
    }

    public ReplayResult replay(AdaptiveStrategyConfig config, List<WindowMetrics> inputMetrics) {
        if (inputMetrics == null || inputMetrics.isEmpty()) {
            logger.warn("No input metrics for replay");
            return new ReplayResult(new ArrayList<>(), new ArrayList<>(),
                    0, 0, config.getInitialWindowSize(), config.getInitialBatchSize(),
                    0, 0, config.getInitialWindowSize(), config.getInitialBatchSize());
        }

        AdaptiveStrategyEngine engine = new AdaptiveStrategyEngine(config);
        List<AdaptiveStrategyEngine.AdjustmentResult> results = new ArrayList<>();

        int totalAdjustments = 0;
        int oscillationEvents = 0;
        int windowSizeChanges = 0;
        int batchSizeChanges = 0;
        long windowSizeSum = 0;
        long batchSizeSum = 0;
        int prevWindowSize = config.getInitialWindowSize();
        int prevBatchSize = config.getInitialBatchSize();

        for (WindowMetrics metrics : inputMetrics) {
            AdaptiveStrategyEngine.AdjustmentResult result = engine.evaluate(metrics);
            results.add(result);

            windowSizeSum += result.getNewWindowSize();
            batchSizeSum += result.getNewBatchSize();

            if (result.isAdjusted()) {
                totalAdjustments++;
            }
            if (result.isOscillationSuppressed()) {
                oscillationEvents++;
            }
            if (result.getNewWindowSize() != prevWindowSize) {
                windowSizeChanges++;
                prevWindowSize = result.getNewWindowSize();
            }
            if (result.getNewBatchSize() != prevBatchSize) {
                batchSizeChanges++;
                prevBatchSize = result.getNewBatchSize();
            }
        }

        int n = inputMetrics.size();
        double avgWindowSize = n > 0 ? (double) windowSizeSum / n : config.getInitialWindowSize();
        double avgBatchSize = n > 0 ? (double) batchSizeSum / n : config.getInitialBatchSize();

        ReplayResult replayResult = new ReplayResult(
                new ArrayList<>(inputMetrics),
                results,
                totalAdjustments,
                oscillationEvents,
                avgWindowSize,
                avgBatchSize,
                windowSizeChanges,
                batchSizeChanges,
                engine.getCurrentWindowSize(),
                engine.getCurrentBatchSize()
        );

        logger.info("Replay complete: {}", replayResult);
        return replayResult;
    }

    public ReplayResult compareConfigs(AdaptiveStrategyConfig configA,
                                       AdaptiveStrategyConfig configB,
                                       List<WindowMetrics> inputMetrics) {
        ReplayResult resultA = replay(configA, inputMetrics);
        ReplayResult resultB = replay(configB, inputMetrics);

        logger.info("Config comparison:");
        logger.info("  Config A: {}", resultA);
        logger.info("  Config B: {}", resultB);

        return resultB;
    }

    public void saveMetricsToFile(List<WindowMetrics> metrics, String filePath) throws IOException {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath))) {
            writer.write("timestamp,throughput_per_sec,latency_ms,drift_ratio,record_count,window_duration_ms,window_size,batch_size\n");
            for (WindowMetrics m : metrics) {
                writer.write(String.format("%d,%.4f,%.4f,%.6f,%d,%d,%d,%d\n",
                        m.getTimestamp(),
                        m.getThroughputPerSec(),
                        m.getLatencyMs(),
                        m.getDriftRatio(),
                        m.getRecordCount(),
                        m.getWindowDurationMs(),
                        m.getCurrentWindowSize(),
                        m.getCurrentBatchSize()));
            }
        }
        logger.info("Saved {} metrics to {}", metrics.size(), filePath);
    }

    public List<WindowMetrics> loadMetricsFromFile(String filePath) throws IOException {
        List<WindowMetrics> metrics = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String line = reader.readLine();
            if (line == null || line.startsWith("timestamp")) {
                line = reader.readLine();
            }
            while (line != null) {
                String[] parts = line.split(",");
                if (parts.length >= 8) {
                    WindowMetrics m = new WindowMetrics();
                    m.setTimestamp(Long.parseLong(parts[0].trim()));
                    m.setThroughputPerSec(Double.parseDouble(parts[1].trim()));
                    m.setLatencyMs(Double.parseDouble(parts[2].trim()));
                    m.setDriftRatio(Double.parseDouble(parts[3].trim()));
                    m.setRecordCount(Long.parseLong(parts[4].trim()));
                    m.setWindowDurationMs(Long.parseLong(parts[5].trim()));
                    m.setCurrentWindowSize(Integer.parseInt(parts[6].trim()));
                    m.setCurrentBatchSize(Integer.parseInt(parts[7].trim()));
                    metrics.add(m);
                }
                line = reader.readLine();
            }
        }
        logger.info("Loaded {} metrics from {}", metrics.size(), filePath);
        return metrics;
    }

    public List<WindowMetrics> generateSyntheticMetrics(int count, double baseThroughput,
                                                        double baseLatency, double variability) {
        List<WindowMetrics> metrics = new ArrayList<>();
        long timestamp = System.currentTimeMillis() - (long) count * 10000;
        int windowSize = 50;
        int batchSize = 50;

        for (int i = 0; i < count; i++) {
            double noise = (Math.random() - 0.5) * 2 * variability;
            double throughput = baseThroughput * (1 + noise);
            double latency = baseLatency * (1 + noise * 0.5);
            double drift = Math.abs(noise) * 0.5;
            long records = (long) (throughput * 10);

            WindowMetrics m = new WindowMetrics(
                    timestamp + (long) i * 10000,
                    Math.max(0, throughput),
                    Math.max(0, latency),
                    Math.min(1.0, Math.max(0, drift)),
                    records,
                    10000,
                    windowSize,
                    batchSize
            );
            metrics.add(m);
        }

        logger.info("Generated {} synthetic metrics", count);
        return metrics;
    }

    public String generateReplayReport(ReplayResult result) {
        StringBuilder sb = new StringBuilder();
        sb.append("=== Adaptive Strategy Replay Report ===\n");
        sb.append(String.format("Total evaluation points: %d\n", result.getMetricsHistory().size()));
        sb.append(String.format("Total adjustments made: %d\n", result.getTotalAdjustments()));
        sb.append(String.format("Oscillation suppression events: %d\n", result.getOscillationEvents()));
        sb.append(String.format("Window size changes: %d\n", result.getWindowSizeChanges()));
        sb.append(String.format("Batch size changes: %d\n", result.getBatchSizeChanges()));
        sb.append(String.format("Average window size: %.2f\n", result.getAvgWindowSize()));
        sb.append(String.format("Average batch size: %.2f\n", result.getAvgBatchSize()));
        sb.append(String.format("Final window size: %.0f\n", result.getFinalWindowSize()));
        sb.append(String.format("Final batch size: %.0f\n", result.getFinalBatchSize()));

        if (!result.getAdjustmentResults().isEmpty()) {
            sb.append("\nRecent adjustments:\n");
            List<AdaptiveStrategyEngine.AdjustmentResult> adjustments = result.getAdjustmentResults();
            int start = Math.max(0, adjustments.size() - 10);
            for (int i = start; i < adjustments.size(); i++) {
                AdaptiveStrategyEngine.AdjustmentResult r = adjustments.get(i);
                if (r.isAdjusted()) {
                    sb.append(String.format("  [%d] window: %d -> %d, batch: %d -> %d (%s)\n",
                            i, r.getMetrics().getCurrentWindowSize(), r.getNewWindowSize(),
                            r.getMetrics().getCurrentBatchSize(), r.getNewBatchSize(),
                            r.getReason()));
                }
            }
        }

        return sb.toString();
    }
}
