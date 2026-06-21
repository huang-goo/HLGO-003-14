/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import com.amazonaws.services.kinesisanalytics.operators.AnomalyJsonToTimestreamPayloadFn;
import com.amazonaws.services.timestream.TimestreamPoint;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class AdaptiveJobIntegration {

    private static final Logger logger = LoggerFactory.getLogger(AdaptiveJobIntegration.class);

    public static class MetricsEmitter extends RichMapFunction<List<TimestreamPoint>, List<TimestreamPoint>> {

        private static final long serialVersionUID = 1L;

        private final AdaptiveStrategyConfig config;
        private transient AdaptiveController controller;
        private transient long lastEvalTime;

        public MetricsEmitter(AdaptiveStrategyConfig config) {
            this.config = config;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            controller = new AdaptiveController(config);
            lastEvalTime = System.currentTimeMillis();
            logger.info("MetricsEmitter opened, adaptive enabled: {}", config.isEnabled());
        }

        @Override
        public List<TimestreamPoint> map(List<TimestreamPoint> value) throws Exception {
            long now = System.currentTimeMillis();
            controller.recordArrival(value.size(), now);

            if (now - lastEvalTime >= config.getEvaluationIntervalMs()) {
                AdaptiveStrategyEngine.AdjustmentResult result = controller.evaluateAndAdjust();
                lastEvalTime = now;

                if (result.isAdjusted()) {
                    logger.info("Adaptive adjustment: window={}, batch={}, reason={}",
                            result.getNewWindowSize(),
                            result.getNewBatchSize(),
                            result.getReason());
                }
                if (result.isOscillationSuppressed()) {
                    logger.warn("Oscillation suppressed: adjustment blocked to prevent noise amplification");
                }
            }

            return value;
        }

        public AdaptiveController getController() {
            return controller;
        }
    }

    public static AdaptiveController createController(ParameterTool parameter) {
        return AdaptiveController.fromParameterTool(parameter);
    }

    public static AdaptiveTimestreamSink createAdaptiveTimestreamSink(
            String region, String dbName, String tableName, AdaptiveStrategyConfig config) {
        return new AdaptiveTimestreamSink(region, dbName, tableName, config);
    }

    public static DataStream<List<TimestreamPoint>> buildAdaptivePipeline(
            StreamExecutionEnvironment env,
            DataStream<String> inputStream,
            ParameterTool parameter,
            AdaptiveStrategyConfig config) {

        return inputStream
                .map(new AnomalyJsonToTimestreamPayloadFn(parameter))
                .name("MaptoTimestreamPayload")
                .map(new MetricsEmitter(config))
                .name("AdaptiveMetricsEmitter");
    }

    public static void startControlServer(AdaptiveController controller, int port) {
        try {
            AdaptiveControlServer server = new AdaptiveControlServer(controller, port);
            server.start();
            logger.info("Adaptive control server started on port {}", port);
        } catch (Exception e) {
            logger.error("Failed to start adaptive control server", e);
        }
    }
}
