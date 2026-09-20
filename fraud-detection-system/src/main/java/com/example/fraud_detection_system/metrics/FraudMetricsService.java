package com.example.fraud_detection_system.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class FraudMetricsService {

    private final Counter totalTransactions;
    private final Counter largeTransactionAlerts;
    private final Counter rapidTransactionAlerts;
    private final Counter locationAnomalyAlerts;
    private final Counter highRiskAlerts;
    private final Counter mediumRiskAlerts;
    private final Counter lowRiskAlerts;

    public FraudMetricsService(MeterRegistry registry) {
        this.totalTransactions = Counter.builder("fraudshield.transactions.total")
                .description("Total transactions processed")
                .register(registry);

        this.largeTransactionAlerts = Counter.builder("fraudshield.fraud.alerts")
                .tag("rule", "LARGE_TRANSACTION")
                .description("Fraud alerts by rule type")
                .register(registry);

        this.rapidTransactionAlerts = Counter.builder("fraudshield.fraud.alerts")
                .tag("rule", "RAPID_TRANSACTIONS")
                .description("Fraud alerts by rule type")
                .register(registry);

        this.locationAnomalyAlerts = Counter.builder("fraudshield.fraud.alerts")
                .tag("rule", "LOCATION_ANOMALY")
                .description("Fraud alerts by rule type")
                .register(registry);

        this.highRiskAlerts = Counter.builder("fraudshield.risk.level")
                .tag("level", "HIGH")
                .description("Alerts by risk level")
                .register(registry);

        this.mediumRiskAlerts = Counter.builder("fraudshield.risk.level")
                .tag("level", "MEDIUM")
                .description("Alerts by risk level")
                .register(registry);

        this.lowRiskAlerts = Counter.builder("fraudshield.risk.level")
                .tag("level", "LOW")
                .description("Alerts by risk level")
                .register(registry);
    }

    public void incrementTotalTransactions() {
        totalTransactions.increment();
    }

    public void incrementFraudAlert(String rule) {
        switch (rule) {
            case "LARGE_TRANSACTION" -> largeTransactionAlerts.increment();
            case "RAPID_TRANSACTIONS" -> rapidTransactionAlerts.increment();
            case "LOCATION_ANOMALY" -> locationAnomalyAlerts.increment();
        }
    }

    public void incrementRiskLevel(String level) {
        switch (level) {
            case "HIGH" -> highRiskAlerts.increment();
            case "MEDIUM" -> mediumRiskAlerts.increment();
            case "LOW" -> lowRiskAlerts.increment();
        }
    }
}