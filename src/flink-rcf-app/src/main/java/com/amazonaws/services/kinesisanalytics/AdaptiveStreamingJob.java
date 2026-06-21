/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics;

import com.amazonaws.services.kinesisanalytics.adaptive.AdaptiveController;
import com.amazonaws.services.kinesisanalytics.adaptive.AdaptiveControlServer;
import com.amazonaws.services.kinesisanalytics.adaptive.AdaptiveStrategyConfig;
import com.amazonaws.services.kinesisanalytics.adaptive.AdaptiveTimestreamSink;
import com.amazonaws.services.kinesisanalytics.operators.AnomalyJsonToTimestreamPayloadFn;
import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import com.amazonaws.services.kinesisanalytics.utils.ParameterToolUtils;
import com.amazonaws.services.timestream.TimestreamInitializer;
import com.amazonaws.services.timestream.TimestreamPoint;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema.Builder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.connectors.kinesis.FlinkKinesisConsumer;
import org.apache.flink.streaming.connectors.kinesis.config.AWSConfigConstants;
import org.apache.flink.streaming.connectors.kinesis.config.ConsumerConfigConstants;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class AdaptiveStreamingJob {

    private static final Logger logger = LoggerFactory.getLogger(AdaptiveStreamingJob.class);

    private static final String DEFAULT_STREAM_NAME = "tep-ingest";
    private static final String DEFAULT_REGION_NAME = "eu-central-1";
    private static final String sideOutputDeliveryStreamName = "flinkSideDeliveryStream";

    private static AdaptiveController adaptiveController;
    private static AdaptiveControlServer controlServer;

    public static DataStream<String> createKinesisSource(StreamExecutionEnvironment env,
                                                         ParameterTool parameter) throws Exception {
        Properties kinesisConsumerConfig = new Properties();
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_REGION,
                parameter.get("KinesisRegion", DEFAULT_REGION_NAME));
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER, "AUTO");

        String adaptiveReadSettingStr = parameter.get("SHARD_USE_ADAPTIVE_READS", "false");

        if (adaptiveReadSettingStr.equals("true")) {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_USE_ADAPTIVE_READS, "true");
        } else {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_INTERVAL_MILLIS,
                    parameter.get("SHARD_GETRECORDS_INTERVAL_MILLIS", "1000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_MAX,
                    parameter.get("SHARD_GETRECORDS_MAX", "10000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.STREAM_INITIAL_POSITION, "LATEST");
        }

        DataStream<String> kinesisStream = env.addSource(new FlinkKinesisConsumer<>(
                parameter.get("InputStreamName", DEFAULT_STREAM_NAME),
                new SimpleStringSchema(),
                kinesisConsumerConfig)).name("KinesisSource");

        return kinesisStream;
    }

    @SuppressWarnings({ "serial" })
    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                5,
                Time.of(10, TimeUnit.SECONDS)
        ));

        ParameterTool parameter;

        if (env instanceof LocalStreamEnvironment) {
            parameter = ParameterToolUtils.fromArgsAndApplicationProperties(args);
        } else {
            Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();
            Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");

            if (flinkProperties == null) {
                throw new RuntimeException(
                        "Unable to load FlinkApplicationProperties properties from the Kinesis Analytics Runtime.");
            }

            parameter = ParameterToolUtils.fromApplicationProperties(flinkProperties);
        }

        logParameters(parameter);

        String region = parameter.get("TimeStreamRegion", "eu-central-1").toString();
        String databaseName = parameter.get("TimeStreamDbName", "kdaflink").toString();
        String tableName = parameter.get("TimeStreamTableName", "kinesisdata1").toString();

        TimestreamInitializer timestreamInitializer = new TimestreamInitializer(region);
        timestreamInitializer.createDatabase(databaseName);
        timestreamInitializer.createTable(databaseName, tableName);

        final OutputTag<String> outputTag = new OutputTag<String>("side-output") {};

        boolean adaptiveEnabled = Boolean.parseBoolean(
                parameter.get("AdaptiveEnabled", "true"));

        AdaptiveStrategyConfig adaptiveConfig = buildAdaptiveConfig(parameter);
        adaptiveController = new AdaptiveController(adaptiveConfig);

        int controlServerPort = Integer.parseInt(parameter.get("AdaptiveControlPort", "8081"));
        if (Boolean.parseBoolean(parameter.get("AdaptiveControlServerEnabled", "true"))) {
            try {
                controlServer = new AdaptiveControlServer(adaptiveController, controlServerPort);
                controlServer.start();
                logger.info("Adaptive control server started on port {}", controlServerPort);
            } catch (Exception e) {
                logger.warn("Failed to start adaptive control server: {}", e.getMessage());
            }
        }

        DataStream<String> input = createKinesisSource(env, parameter)
                .process(new ProcessFunction<String, String>() {
                    @Override
                    public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
                        out.collect(value);
                        JsonNode jsonTree = new ObjectMapper().readTree(value);
                        Builder csvSchemaBuilder = CsvSchema.builder();
                        jsonTree.fieldNames().forEachRemaining(fieldName -> {
                            csvSchemaBuilder.addColumn(fieldName);
                        });
                        CsvSchema csvSchema = csvSchemaBuilder.build();
                        CsvMapper csvMapper = new CsvMapper();
                        String csvOut = csvMapper.writerFor(JsonNode.class)
                                .with(csvSchema)
                                .writeValueAsString(jsonTree);
                        ctx.output(outputTag, csvOut);
                    }
                }).name("rawCsvEmitter");

        DataStream<List<TimestreamPoint>> mainStream = createKinesisSource(env, parameter)
                .map(new AnomalyJsonToTimestreamPayloadFn(parameter))
                .name("MaptoTimestreamPayload")
                .map(value -> {
                    if (adaptiveEnabled && adaptiveController != null) {
                        adaptiveController.recordArrival(value.size());
                        if (adaptiveController.shouldEvaluate()) {
                            var result = adaptiveController.evaluateAndAdjust();
                            if (result.isAdjusted()) {
                                logger.info("Adaptive params: window={}, batch={}, reason={}",
                                        result.getNewWindowSize(),
                                        result.getNewBatchSize(),
                                        result.getReason());
                            }
                        }
                    }
                    return value;
                })
                .name("AdaptiveMetricsCollector");

        if (adaptiveEnabled) {
            AdaptiveTimestreamSink adaptiveSink = new AdaptiveTimestreamSink(
                    region, databaseName, tableName, adaptiveConfig);
            mainStream.addSink(adaptiveSink).name("AdaptiveTimeStreamSink");
            logger.info("Using adaptive Timestream sink with initial batch size: {}",
                    adaptiveConfig.getInitialBatchSize());
        } else {
            int batchSize = Integer.parseInt(parameter.get("TimeStreamIngestBatchSize", "50"));
            mainStream.addSink(new com.amazonaws.services.timestream.TimestreamSink(
                    region, databaseName, tableName, batchSize))
                    .name("TimeStreamSink");
            logger.info("Using static Timestream sink with batch size: {}", batchSize);
        }

        DataStream<String> sideStream = ((SingleOutputStreamOperator<String>) input).getSideOutput(outputTag);
        logger.info("Side output stream created");

        System.out.println(env.getExecutionPlan());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown hook triggered, stopping control server");
            if (controlServer != null) {
                controlServer.stop();
            }
        }));

        env.execute("Amazon Timestream Flink Anomaly Detection Sink (Adaptive)");
    }

    private static AdaptiveStrategyConfig buildAdaptiveConfig(ParameterTool parameter) {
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
                parameter.get("InitialBatchSize",
                        parameter.get("TimeStreamIngestBatchSize", "50"))));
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

        return config;
    }

    private static void logParameters(ParameterTool parameter) {
        ArrayList<String> params = new ArrayList<String>();
        String nl = "\n";

        params.add(nl + "InputStreamName: " + parameter.get("InputStreamName") + nl);
        params.add("AdaptiveEnabled: " + parameter.get("AdaptiveEnabled", "true") + nl);
        params.add("InitialWindowSize: " + parameter.get("InitialWindowSize", "50") + nl);
        params.add("InitialBatchSize: " + parameter.get("InitialBatchSize", "50") + nl);
        params.add("TargetThroughputPerSec: " + parameter.get("TargetThroughputPerSec", "1000.0") + nl);
        params.add("TargetLatencyMs: " + parameter.get("TargetLatencyMs", "500.0") + nl);
        params.add("MaxDriftRatio: " + parameter.get("MaxDriftRatio", "0.1") + nl);
        params.add("MaxAdjustmentRatio: " + parameter.get("MaxAdjustmentRatio", "0.3") + nl);
        params.add("HysteresisFactor: " + parameter.get("HysteresisFactor", "0.2") + nl);
        params.add("CooldownPeriodMs: " + parameter.get("CooldownPeriodMs", "30000") + nl);
        params.add("MaxOscillationCount: " + parameter.get("MaxOscillationCount", "3") + nl);

        logger.info("APPLICATION PARAMETERS: " + nl + params);
    }

    public static AdaptiveController getAdaptiveController() {
        return adaptiveController;
    }
}
