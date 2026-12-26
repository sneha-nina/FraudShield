package com.example.fraud_detection_system.streams;

import com.example.fraud_detection_system.metrics.FraudMetricsService;
import com.example.fraud_detection_system.model.FraudAlert;
import com.example.fraud_detection_system.model.Transaction;
import com.example.fraud_detection_system.rules.LargeTransactionRule;
import com.example.fraud_detection_system.rules.LocationRule;
import com.example.fraud_detection_system.rules.VelocityRule;
import com.example.fraud_detection_system.scoring.RiskScoreEngine;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FraudDetectionStreamTest {

    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    @TempDir
    Path stateDir;

    @Test
    void reportsEachRapidBurstOnceButNeverHidesALargeTransaction() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RiskScoreEngine engine = new RiskScoreEngine(
                new LargeTransactionRule(10000.0), new LocationRule(), new VelocityRule(5));
        StreamsBuilder builder = new StreamsBuilder();
        new FraudDetectionStream(engine, new FraudMetricsService(registry)).buildPipeline(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());

        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), props)) {
            TestInputTopic<String, Transaction> input = driver.createInputTopic(
                    "transactions", new StringSerializer(), new JsonSerializer<Transaction>());
            TestOutputTopic<String, FraudAlert> output = driver.createOutputTopic(
                    "fraud-alerts", new StringDeserializer(),
                    new JsonDeserializer<>(FraudAlert.class));

            // First burst: 6 transactions, one alert
            for (int i = 0; i < 6; i++) {
                send(input, 100, i * 5);
            }
            assertEquals(1, output.readValuesToList().size());

            // Large transaction during the same burst: still alerts
            send(input, 50_000, 30);
            List<FraudAlert> alerts = output.readValuesToList();
            assertEquals(1, alerts.size());
            assertEquals(FraudAlert.AlertType.LARGE_TRANSACTION, alerts.get(0).alertType());
            assertTrue(alerts.get(0).description().contains("Risk Score: 50"));

            // New burst after a quiet gap: one new alert
            for (int i = 0; i < 5; i++) {
                send(input, 100, 200 + i * 5);
            }
            assertEquals(1, output.readValuesToList().size());

            assertEquals(2.0, registry.get("fraudshield.fraud.alerts")
                    .tag("rule", "RAPID_TRANSACTIONS").counter().count());
        }
    }

    private void send(TestInputTopic<String, Transaction> input, double amount, int second) {
        input.pipeInput("user1", new Transaction(
                UUID.randomUUID().toString(), "user1", amount, START.plusSeconds(second), "Delhi"));
    }
}