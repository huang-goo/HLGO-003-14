/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.adaptive;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

public class AdaptiveControlServer {

    private static final Logger logger = LoggerFactory.getLogger(AdaptiveControlServer.class);

    private final AdaptiveController controller;
    private final int port;
    private HttpServer server;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public AdaptiveControlServer(AdaptiveController controller, int port) {
        this.controller = controller;
        this.port = port;
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newFixedThreadPool(4));

        server.createContext("/api/adaptive/status", new StatusHandler());
        server.createContext("/api/adaptive/config", new ConfigHandler());
        server.createContext("/api/adaptive/parameters", new ParametersHandler());
        server.createContext("/api/adaptive/history", new HistoryHandler());
        server.createContext("/api/adaptive/oscillation/reset", new ResetOscillationHandler());
        server.createContext("/api/adaptive/enable", new EnableHandler());
        server.createContext("/api/adaptive/disable", new DisableHandler());
        server.createContext("/api/adaptive/replay", new ReplayHandler());
        server.createContext("/api/adaptive/metrics", new MetricsHandler());
        server.createContext("/health", new HealthHandler());

        server.start();
        logger.info("AdaptiveControlServer started on port {}", port);
    }

    public void stop() {
        if (server != null) {
            server.stop(0);
            logger.info("AdaptiveControlServer stopped");
        }
    }

    private abstract class BaseHandler implements HttpHandler {
        protected void sendJsonResponse(HttpExchange exchange, int statusCode, Object body)
                throws IOException {
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");

            String response = objectMapper.writeValueAsString(body);
            byte[] responseBytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(statusCode, responseBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(responseBytes);
            }
        }

        protected void sendErrorResponse(HttpExchange exchange, int statusCode, String message)
                throws IOException {
            Map<String, Object> error = new HashMap<>();
            error.put("error", message);
            error.put("status", statusCode);
            sendJsonResponse(exchange, statusCode, error);
        }

        protected <T> T parseRequestBody(HttpExchange exchange, Class<T> clazz) throws IOException {
            try (InputStream is = exchange.getRequestBody()) {
                return objectMapper.readValue(is, clazz);
            }
        }

        protected Map<String, String> getQueryParams(HttpExchange exchange) {
            Map<String, String> params = new HashMap<>();
            String query = exchange.getRequestURI().getQuery();
            if (query != null) {
                for (String param : query.split("&")) {
                    String[] parts = param.split("=", 2);
                    if (parts.length == 2) {
                        params.put(parts[0], parts[1]);
                    }
                }
            }
            return params;
        }

        protected boolean isOptionsRequest(HttpExchange exchange) {
            return "OPTIONS".equalsIgnoreCase(exchange.getRequestMethod());
        }

        protected void handleOptions(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            exchange.sendResponseHeaders(204, -1);
        }
    }

    private class StatusHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Map<String, Object> status = controller.getStatus();
                sendJsonResponse(exchange, 200, status);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class ConfigHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                AdaptiveStrategyConfig config = controller.getConfig();
                Map<String, Object> configMap = new HashMap<>();
                configMap.put("enabled", config.isEnabled());
                configMap.put("minWindowSize", config.getMinWindowSize());
                configMap.put("maxWindowSize", config.getMaxWindowSize());
                configMap.put("initialWindowSize", config.getInitialWindowSize());
                configMap.put("minBatchSize", config.getMinBatchSize());
                configMap.put("maxBatchSize", config.getMaxBatchSize());
                configMap.put("initialBatchSize", config.getInitialBatchSize());
                configMap.put("targetThroughputPerSec", config.getTargetThroughputPerSec());
                configMap.put("targetLatencyMs", config.getTargetLatencyMs());
                configMap.put("maxDriftRatio", config.getMaxDriftRatio());
                configMap.put("evaluationIntervalMs", config.getEvaluationIntervalMs());
                configMap.put("cooldownPeriodMs", config.getCooldownPeriodMs());
                configMap.put("hysteresisFactor", config.getHysteresisFactor());
                configMap.put("maxAdjustmentRatio", config.getMaxAdjustmentRatio());
                configMap.put("emaAlpha", config.getEmaAlpha());
                configMap.put("maxOscillationCount", config.getMaxOscillationCount());
                configMap.put("oscillationWindowMs", config.getOscillationWindowMs());
                sendJsonResponse(exchange, 200, configMap);
            } else if ("PUT".equalsIgnoreCase(exchange.getRequestMethod())) {
                try {
                    Map<String, Object> updates = parseRequestBody(exchange, Map.class);
                    AdaptiveStrategyConfig config = controller.getConfig();
                    if (updates.containsKey("targetThroughputPerSec")) {
                        config.setTargetThroughputPerSec(
                                ((Number) updates.get("targetThroughputPerSec")).doubleValue());
                    }
                    if (updates.containsKey("targetLatencyMs")) {
                        config.setTargetLatencyMs(
                                ((Number) updates.get("targetLatencyMs")).doubleValue());
                    }
                    if (updates.containsKey("maxDriftRatio")) {
                        config.setMaxDriftRatio(
                                ((Number) updates.get("maxDriftRatio")).doubleValue());
                    }
                    if (updates.containsKey("maxAdjustmentRatio")) {
                        config.setMaxAdjustmentRatio(
                                ((Number) updates.get("maxAdjustmentRatio")).doubleValue());
                    }
                    if (updates.containsKey("hysteresisFactor")) {
                        config.setHysteresisFactor(
                                ((Number) updates.get("hysteresisFactor")).doubleValue());
                    }
                    if (updates.containsKey("cooldownPeriodMs")) {
                        config.setCooldownPeriodMs(
                                ((Number) updates.get("cooldownPeriodMs")).intValue());
                    }
                    if (updates.containsKey("evaluationIntervalMs")) {
                        config.setEvaluationIntervalMs(
                                ((Number) updates.get("evaluationIntervalMs")).intValue());
                    }
                    if (updates.containsKey("minWindowSize")) {
                        config.setMinWindowSize(
                                ((Number) updates.get("minWindowSize")).intValue());
                    }
                    if (updates.containsKey("maxWindowSize")) {
                        config.setMaxWindowSize(
                                ((Number) updates.get("maxWindowSize")).intValue());
                    }
                    if (updates.containsKey("minBatchSize")) {
                        config.setMinBatchSize(
                                ((Number) updates.get("minBatchSize")).intValue());
                    }
                    if (updates.containsKey("maxBatchSize")) {
                        config.setMaxBatchSize(
                                ((Number) updates.get("maxBatchSize")).intValue());
                    }
                    Map<String, Object> result = new HashMap<>();
                    result.put("success", true);
                    result.put("message", "Config updated");
                    sendJsonResponse(exchange, 200, result);
                } catch (Exception e) {
                    sendErrorResponse(exchange, 400, "Invalid config: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class ParametersHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Map<String, Object> params = new HashMap<>();
                params.put("windowSize", controller.getWindowSize());
                params.put("batchSize", controller.getBatchSize());
                sendJsonResponse(exchange, 200, params);
            } else if ("PUT".equalsIgnoreCase(exchange.getRequestMethod())) {
                try {
                    Map<String, Object> body = parseRequestBody(exchange, Map.class);
                    Integer windowSize = body.containsKey("windowSize")
                            ? ((Number) body.get("windowSize")).intValue() : null;
                    Integer batchSize = body.containsKey("batchSize")
                            ? ((Number) body.get("batchSize")).intValue() : null;

                    int currentWindow = controller.getWindowSize();
                    int currentBatch = controller.getBatchSize();
                    controller.forceSetParameters(
                            windowSize != null ? windowSize : currentWindow,
                            batchSize != null ? batchSize : currentBatch
                    );

                    Map<String, Object> result = new HashMap<>();
                    result.put("success", true);
                    result.put("windowSize", controller.getWindowSize());
                    result.put("batchSize", controller.getBatchSize());
                    result.put("message", "Parameters updated");
                    sendJsonResponse(exchange, 200, result);
                } catch (Exception e) {
                    sendErrorResponse(exchange, 400, "Invalid parameters: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class HistoryHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Map<String, String> queryParams = getQueryParams(exchange);
                int limit = queryParams.containsKey("limit")
                        ? Integer.parseInt(queryParams.get("limit")) : 100;

                List<AdaptiveStateManager.AdjustmentHistoryEntry> history =
                        controller.getAdjustmentHistory();
                int start = Math.max(0, history.size() - limit);
                List<AdaptiveStateManager.AdjustmentHistoryEntry> result =
                        history.subList(start, history.size());

                Map<String, Object> response = new HashMap<>();
                response.put("total", history.size());
                response.put("returned", result.size());
                response.put("entries", result);
                sendJsonResponse(exchange, 200, response);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class ResetOscillationHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                controller.resetOscillationProtection();
                Map<String, Object> result = new HashMap<>();
                result.put("success", true);
                result.put("message", "Oscillation protection reset");
                sendJsonResponse(exchange, 200, result);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class EnableHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                controller.setEnabled(true);
                Map<String, Object> result = new HashMap<>();
                result.put("success", true);
                result.put("message", "Adaptive engine enabled");
                sendJsonResponse(exchange, 200, result);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class DisableHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                controller.setEnabled(false);
                Map<String, Object> result = new HashMap<>();
                result.put("success", true);
                result.put("message", "Adaptive engine disabled");
                sendJsonResponse(exchange, 200, result);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class ReplayHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                try {
                    Map<String, Object> body = parseRequestBody(exchange, Map.class);
                    int count = body.containsKey("count")
                            ? ((Number) body.get("count")).intValue() : 100;
                    double baseThroughput = body.containsKey("baseThroughput")
                            ? ((Number) body.get("baseThroughput")).doubleValue() : 1000.0;
                    double baseLatency = body.containsKey("baseLatency")
                            ? ((Number) body.get("baseLatency")).doubleValue() : 300.0;
                    double variability = body.containsKey("variability")
                            ? ((Number) body.get("variability")).doubleValue() : 0.3;

                    ReplayVerifier verifier = new ReplayVerifier();
                    List<WindowMetrics> metrics = verifier.generateSyntheticMetrics(
                            count, baseThroughput, baseLatency, variability);

                    AdaptiveStrategyConfig testConfig = controller.getConfig();
                    ReplayVerifier.ReplayResult result = verifier.replay(testConfig, metrics);

                    Map<String, Object> response = new HashMap<>();
                    response.put("success", true);
                    response.put("totalAdjustments", result.getTotalAdjustments());
                    response.put("oscillationEvents", result.getOscillationEvents());
                    response.put("avgWindowSize", result.getAvgWindowSize());
                    response.put("avgBatchSize", result.getAvgBatchSize());
                    response.put("windowSizeChanges", result.getWindowSizeChanges());
                    response.put("batchSizeChanges", result.getBatchSizeChanges());
                    response.put("finalWindowSize", result.getFinalWindowSize());
                    response.put("finalBatchSize", result.getFinalBatchSize());
                    response.put("report", verifier.generateReplayReport(result));
                    sendJsonResponse(exchange, 200, response);
                } catch (Exception e) {
                    logger.error("Replay error", e);
                    sendErrorResponse(exchange, 500, "Replay failed: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class MetricsHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (isOptionsRequest(exchange)) {
                handleOptions(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                MetricsCollector collector = controller.getMetricsCollector();
                Map<String, Object> metrics = new HashMap<>();
                metrics.put("emaThroughput", collector.getEmaThroughput());
                metrics.put("emaLatency", collector.getEmaLatency());
                metrics.put("emaDrift", collector.getEmaDrift());
                metrics.put("recordsSinceLastEval", collector.getRecordsSinceLastEvaluation());
                sendJsonResponse(exchange, 200, metrics);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    private class HealthHandler extends BaseHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Map<String, Object> health = new HashMap<>();
                health.put("status", "healthy");
                health.put("adaptiveEnabled", controller.getConfig().isEnabled());
                health.put("oscillationDetected",
                        controller.getStrategyEngine().isOscillationDetected());
                sendJsonResponse(exchange, 200, health);
            } else {
                sendErrorResponse(exchange, 405, "Method not allowed");
            }
        }
    }

    public int getPort() {
        return port;
    }
}
