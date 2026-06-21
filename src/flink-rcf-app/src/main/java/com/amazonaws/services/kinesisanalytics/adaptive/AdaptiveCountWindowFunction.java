/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class AdaptiveCountWindowFunction<IN, OUT> extends KeyedProcessFunction<String, IN, OUT> {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveCountWindowFunction.class);

    private final AdaptiveStrategyConfig config;
    private final WindowContextFunction<IN, OUT> windowFunction;

    private transient ListState<IN> bufferedElements;
    private transient ValueState<Integer> currentWindowSizeState;
    private transient ValueState<Long> windowStartTimeState;

    private transient MetricsCollector metricsCollector;
    private transient AdaptiveStrategyEngine strategyEngine;

    public interface WindowContextFunction<IN, OUT> extends java.io.Serializable {
        void process(List<IN> elements, Collector<OUT> out) throws Exception;
    }

    public AdaptiveCountWindowFunction(AdaptiveStrategyConfig config,
                                       WindowContextFunction<IN, OUT> windowFunction) {
        this.config = config;
        this.windowFunction = windowFunction;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        ListStateDescriptor<IN> bufferDesc = new ListStateDescriptor<>(
                "adaptive-window-buffer",
                TypeInformation.of(new TypeHint<IN>() {}));
        bufferedElements = getRuntimeContext().getListState(bufferDesc);

        ValueStateDescriptor<Integer> windowSizeDesc = new ValueStateDescriptor<>(
                "current-window-size",
                Integer.class);
        currentWindowSizeState = getRuntimeContext().getState(windowSizeDesc);

        ValueStateDescriptor<Long> startTimeDesc = new ValueStateDescriptor<>(
                "window-start-time",
                Long.class);
        windowStartTimeState = getRuntimeContext().getState(startTimeDesc);

        metricsCollector = new MetricsCollector(config);
        strategyEngine = new AdaptiveStrategyEngine(config);

        if (currentWindowSizeState.value() == null) {
            currentWindowSizeState.update(config.getInitialWindowSize());
        }
        if (windowStartTimeState.value() == null) {
            windowStartTimeState.update(System.currentTimeMillis());
        }
    }

    @Override
    public void processElement(IN value, Context ctx, Collector<OUT> out) throws Exception {
        bufferedElements.add(value);
        metricsCollector.recordArrival(1, ctx.timestamp() > 0 ? ctx.timestamp() : System.currentTimeMillis());

        int currentSize = getBufferSize();
        int windowSize = currentWindowSizeState.value();

        if (currentSize >= windowSize) {
            fireWindow(out);
        }
    }

    private void fireWindow(Collector<OUT> out) throws Exception {
        List<IN> elements = new ArrayList<>();
        for (IN element : bufferedElements.get()) {
            elements.add(element);
        }

        long windowStart = windowStartTimeState.value();
        long windowDuration = System.currentTimeMillis() - windowStart;

        windowFunction.process(elements, out);

        bufferedElements.clear();
        windowStartTimeState.update(System.currentTimeMillis());

        WindowMetrics metrics = metricsCollector.evaluateAndReset();
        metrics.setCurrentWindowSize(currentWindowSizeState.value());

        AdaptiveStrategyEngine.AdjustmentResult result = strategyEngine.evaluate(metrics);
        if (result.isAdjusted()) {
            currentWindowSizeState.update(result.getNewWindowSize());
            metricsCollector.updateCurrentParams(result.getNewWindowSize(), result.getNewBatchSize());
            logger.info("Window size adjusted: {} -> {}, reason: {}",
                    metrics.getCurrentWindowSize(), result.getNewWindowSize(), result.getReason());
        }
    }

    private int getBufferSize() throws Exception {
        int count = 0;
        for (IN ignored : bufferedElements.get()) {
            count++;
        }
        return count;
    }

    public int getCurrentWindowSize() {
        return strategyEngine.getCurrentWindowSize();
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public AdaptiveStrategyEngine getStrategyEngine() {
        return strategyEngine;
    }
}
