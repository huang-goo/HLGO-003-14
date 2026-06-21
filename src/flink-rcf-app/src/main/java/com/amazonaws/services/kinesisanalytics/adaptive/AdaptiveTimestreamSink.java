/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWriteClientBuilder;
import com.amazonaws.services.timestreamwrite.model.*;
import com.amazonaws.services.timestreamwrite.model.Record;
import com.amazonaws.services.timestream.TimestreamPoint;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class AdaptiveTimestreamSink extends RichSinkFunction<List<TimestreamPoint>>
        implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveTimestreamSink.class);

    private static final long RECORDS_FLUSH_INTERVAL_MILLISECONDS = 60L * 1000L;

    private final String region;
    private final String db;
    private final String table;
    private final AdaptiveStrategyConfig config;

    private transient AmazonTimestreamWrite writeClient;
    private transient BlockingQueue<Record> bufferedRecords;
    private transient ListState<Record> checkPointedState;
    private transient ValueState<Integer> batchSizeState;

    private final AtomicInteger currentBatchSize = new AtomicInteger();
    private long emptyListTimestamp;
    private long lastEvaluationTime;

    private transient MetricsCollector metricsCollector;
    private transient AdaptiveStrategyEngine strategyEngine;
    private transient AdaptiveStateManager stateManager;

    public AdaptiveTimestreamSink(String region, String databaseName, String tableName,
                                   AdaptiveStrategyConfig config) {
        this.region = region;
        this.db = databaseName;
        this.table = tableName;
        this.config = config;
        this.currentBatchSize.set(config.getInitialBatchSize());
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        final ClientConfiguration clientConfiguration = new ClientConfiguration()
                .withMaxConnections(5000)
                .withRequestTimeout(20 * 1000)
                .withMaxErrorRetry(10);

        this.writeClient = AmazonTimestreamWriteClientBuilder.standard()
                .withRegion(this.region)
                .withClientConfiguration(clientConfiguration)
                .build();

        this.bufferedRecords = new LinkedBlockingQueue<>();
        this.emptyListTimestamp = System.currentTimeMillis();
        this.lastEvaluationTime = System.currentTimeMillis();

        metricsCollector = new MetricsCollector(config);
        strategyEngine = new AdaptiveStrategyEngine(config);
        stateManager = new AdaptiveStateManager(config, strategyEngine, metricsCollector);

        metricsCollector.updateCurrentParams(config.getInitialWindowSize(), currentBatchSize.get());

        logger.info("AdaptiveTimestreamSink opened, initial batch size: {}", currentBatchSize.get());
    }

    @Override
    public void invoke(List<TimestreamPoint> points, Context context) throws Exception {
        long eventTime = context.timestamp() > 0 ? context.timestamp() : System.currentTimeMillis();
        int recordCount = points.size();

        bufferedRecords.addAll(createRecordList(points));
        metricsCollector.recordArrival(recordCount, eventTime);

        long now = System.currentTimeMillis();
        if (now - lastEvaluationTime >= config.getEvaluationIntervalMs()) {
            evaluateAndAdjust(now);
        }

        if (shouldPublish()) {
            flushBufferedRecords();
        }
    }

    private void evaluateAndAdjust(long now) {
        lastEvaluationTime = now;

        WindowMetrics metrics = metricsCollector.evaluateAndReset();
        metrics.setCurrentWindowSize(config.getInitialWindowSize());
        metrics.setCurrentBatchSize(currentBatchSize.get());

        AdaptiveStrategyEngine.AdjustmentResult result = strategyEngine.evaluate(metrics);

        if (result.isAdjusted()) {
            int oldBatchSize = currentBatchSize.get();
            currentBatchSize.set(result.getNewBatchSize());
            metricsCollector.updateCurrentParams(result.getNewWindowSize(), result.getNewBatchSize());

            stateManager.recordAdjustment(result);

            logger.info("Batch size adjusted: {} -> {}, window target: {}, reason: {}",
                    oldBatchSize, result.getNewBatchSize(),
                    result.getNewWindowSize(), result.getReason());

            if (result.isOscillationSuppressed()) {
                logger.warn("Oscillation suppression active!");
            }
        }
    }

    private boolean shouldPublish() {
        int batchSize = currentBatchSize.get();
        if (bufferedRecords.size() >= batchSize) {
            return true;
        } else if (System.currentTimeMillis() - emptyListTimestamp >= RECORDS_FLUSH_INTERVAL_MILLISECONDS) {
            logger.debug("Records after flush interval should get published");
            return true;
        }
        return false;
    }

    private void flushBufferedRecords() {
        int batchSize = currentBatchSize.get();
        while (bufferedRecords.size() >= batchSize ||
               (!bufferedRecords.isEmpty() &&
                System.currentTimeMillis() - emptyListTimestamp >= RECORDS_FLUSH_INTERVAL_MILLISECONDS)) {
            List<Record> recordsToSend = new ArrayList<>(batchSize);
            bufferedRecords.drainTo(recordsToSend, batchSize);
            if (!recordsToSend.isEmpty()) {
                writeBatch(recordsToSend);
            }
            if (bufferedRecords.isEmpty()) {
                break;
            }
        }
    }

    private List<Record> createRecordList(List<TimestreamPoint> pointsCollection) {
        return pointsCollection.stream().map(point -> new Record()
                .withDimensions(point.getDimensions().entrySet().stream()
                        .map(entry -> new Dimension()
                                .withValue(entry.getValue())
                                .withName(entry.getKey()))
                        .collect(Collectors.toList()))
                .withMeasureValue(point.getMeasureValue())
                .withTimeUnit(point.getTimeUnit())
                .withMeasureName(point.getMeasureName())
                .withMeasureValueType(point.getMeasureValueType())
                .withTime(String.valueOf(point.getTime())))
                .collect(Collectors.toList());
    }

    private void writeBatch(List<Record> recordsToSend) {
        WriteRecordsRequest writeRecordsRequest = new WriteRecordsRequest()
                .withDatabaseName(this.db)
                .withTableName(this.table)
                .withRecords(recordsToSend);

        try {
            WriteRecordsResult writeRecordsResult = this.writeClient.writeRecords(writeRecordsRequest);
            logger.debug("writeRecords Status: {}", writeRecordsResult.getSdkHttpMetadata().getHttpStatusCode());
            emptyListTimestamp = System.currentTimeMillis();
        } catch (RejectedRecordsException e) {
            List<RejectedRecord> rejectedRecords = e.getRejectedRecords();
            logger.warn("Rejected Records -> {}", rejectedRecords.size());
            for (int i = rejectedRecords.size() - 1; i >= 0; i--) {
                logger.warn("Discarding Malformed Record -> {}", rejectedRecords.get(i).toString());
            }
        } catch (Exception e) {
            logger.error("Error writing batch: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (!bufferedRecords.isEmpty()) {
            flushBufferedRecords();
        }
        super.close();
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        checkPointedState.clear();
        for (Record record : bufferedRecords) {
            checkPointedState.add(record);
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<Record> descriptor = new ListStateDescriptor<>(
                "adaptive-record-list", Record.class);
        checkPointedState = context.getOperatorStateStore().getListState(descriptor);

        if (context.isRestored()) {
            if (bufferedRecords == null) {
                bufferedRecords = new LinkedBlockingQueue<>();
            }
            for (Record element : checkPointedState.get()) {
                bufferedRecords.add(element);
            }
            logger.info("Restored {} records from checkpoint", bufferedRecords.size());
        }
    }

    public int getCurrentBatchSize() {
        return currentBatchSize.get();
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public AdaptiveStrategyEngine getStrategyEngine() {
        return strategyEngine;
    }

    public AdaptiveStateManager getStateManager() {
        return stateManager;
    }

    public AdaptiveStrategyConfig getConfig() {
        return config;
    }

    public void forceSetBatchSize(int batchSize) {
        int clamped = Math.max(config.getMinBatchSize(), Math.min(config.getMaxBatchSize(), batchSize));
        currentBatchSize.set(clamped);
        strategyEngine.forceSetParameters(config.getInitialWindowSize(), clamped);
        logger.info("Batch size force set to: {}", clamped);
    }

    public void resetOscillationProtection() {
        strategyEngine.resetOscillationProtection();
    }
}
