/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

public class MetricsCollector implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(MetricsCollector.class);

    private final LongAdder recordCounter = new LongAdder();
    private final LongAdder totalLatencyNs = new LongAdder();
    private final LongAdder latencySampleCount = new LongAdder();
    private final AtomicLong lastEvaluationTime = new AtomicLong(System.currentTimeMillis());
    private final AtomicLong windowStartTime = new AtomicLong(System.currentTimeMillis());

    private final AtomicReference<Double> emaThroughput = new AtomicReference<>(0.0);
    private final AtomicReference<Double> emaLatency = new AtomicReference<>(0.0);
    private final AtomicReference<Double> emaDrift = new AtomicReference<>(0.0);

    private final AdaptiveStrategyConfig config;

    private volatile double currentWindowSize;
    private volatile int currentBatchSize;
    private volatile long lastRecordTimestamp = System.currentTimeMillis();

    public MetricsCollector(AdaptiveStrategyConfig config) {
        this.config = config;
        this.currentWindowSize = config.getInitialWindowSize();
        this.currentBatchSize = config.getInitialBatchSize();
    }

    public void recordArrival(long count, long eventTime) {
        recordCounter.add(count);
        long now = System.currentTimeMillis();
        long latency = now - eventTime;
        if (latency >= 0) {
            totalLatencyNs.add(latency);
            latencySampleCount.increment();
        }
        lastRecordTimestamp = now;
    }

    public void recordArrival(long count) {
        recordArrival(count, System.currentTimeMillis());
    }

    public WindowMetrics evaluateAndReset() {
        long now = System.currentTimeMillis();
        long evalStartTime = lastEvaluationTime.getAndSet(now);
        long windowDurationMs = now - evalStartTime;

        long records = recordCounter.sumThenReset();
        long samples = latencySampleCount.sumThenReset();
        long totalLat = totalLatencyNs.sumThenReset();

        double throughputPerSec = windowDurationMs > 0
                ? (records * 1000.0) / windowDurationMs
                : 0.0;

        double avgLatencyMs = samples > 0
                ? (totalLat * 1.0) / samples
                : 0.0;

        double driftRatio = calculateDriftRatio(records, windowDurationMs);

        double alpha = config.getEmaAlpha();
        double newEmaThroughput = emaThroughput.get() * (1 - alpha) + throughputPerSec * alpha;
        double newEmaLatency = emaLatency.get() * (1 - alpha) + avgLatencyMs * alpha;
        double newEmaDrift = emaDrift.get() * (1 - alpha) + driftRatio * alpha;

        emaThroughput.set(newEmaThroughput);
        emaLatency.set(newEmaLatency);
        emaDrift.set(newEmaDrift);

        WindowMetrics metrics = new WindowMetrics(
                now,
                newEmaThroughput,
                newEmaLatency,
                newEmaDrift,
                records,
                windowDurationMs,
                (int) currentWindowSize,
                currentBatchSize
        );

        logger.debug("Metrics evaluated: {}", metrics);
        return metrics;
    }

    private double calculateDriftRatio(long records, long windowDurationMs) {
        if (currentWindowSize <= 0 || windowDurationMs <= 0) {
            return 0.0;
        }
        double expectedRecordsPerWindow = currentWindowSize;
        double actualRecordsInPeriod = records;
        double expectedDurationForWindow = 1000.0 * currentWindowSize /
                Math.max(emaThroughput.get(), 1.0);
        double drift = Math.abs(windowDurationMs - expectedDurationForWindow) /
                Math.max(expectedDurationForWindow, 1.0);
        return Math.min(drift, 1.0);
    }

    public double getEmaThroughput() {
        return emaThroughput.get();
    }

    public double getEmaLatency() {
        return emaLatency.get();
    }

    public double getEmaDrift() {
        return emaDrift.get();
    }

    public void updateCurrentParams(int windowSize, int batchSize) {
        this.currentWindowSize = windowSize;
        this.currentBatchSize = batchSize;
    }

    public long getRecordsSinceLastEvaluation() {
        return recordCounter.sum();
    }

    public void resetWindowStart() {
        windowStartTime.set(System.currentTimeMillis());
    }

    public long getWindowElapsedMs() {
        return System.currentTimeMillis() - windowStartTime.get();
    }
}
