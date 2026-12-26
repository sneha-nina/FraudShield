package com.example.fraud_detection_system.rules;

import com.example.fraud_detection_system.model.RiskLevel;
import com.example.fraud_detection_system.model.RiskScore;
import com.example.fraud_detection_system.model.Transaction;
import com.example.fraud_detection_system.rules.LargeTransactionRule;
import com.example.fraud_detection_system.rules.LocationRule;
import com.example.fraud_detection_system.rules.VelocityRule;
import com.example.fraud_detection_system.scoring.RiskScoreEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class RiskScoreEngineTest {

    private RiskScoreEngine engine;

    @BeforeEach
    void setUp() {
        engine = new RiskScoreEngine(
                new LargeTransactionRule(10000.0),
                new LocationRule(),
                new VelocityRule(5));
    }

    @Test
    void shouldReturnCleanForNormalTransaction() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 500.0, Instant.now(), "Delhi");

        RiskScore score = engine.evaluate(transaction, 1, "Delhi",
                Instant.now().minusSeconds(60).toEpochMilli());

        assertEquals(0, score.totalScore());
        assertEquals(RiskLevel.CLEAN, score.riskLevel());
        assertTrue(score.triggeredRules().isEmpty());
    }

    @Test
    void shouldReturnLowForLargeTransaction() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 15000.0, Instant.now(), "Delhi");

        RiskScore score = engine.evaluate(transaction, 1, "Delhi",
                Instant.now().minusSeconds(60).toEpochMilli());

        assertEquals(30, score.totalScore());
        assertEquals(RiskLevel.LOW, score.riskLevel());
        assertTrue(score.triggeredRules().contains("LARGE_TRANSACTION"));
    }

    @Test
    void shouldReturnMediumForLocationAnomaly() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 500.0, Instant.now(), "Dubai");

        RiskScore score = engine.evaluate(transaction, 1, "Delhi",
                Instant.now().minusSeconds(2).toEpochMilli());

        assertEquals(50, score.totalScore());
        assertEquals(RiskLevel.MEDIUM, score.riskLevel());
        assertTrue(score.triggeredRules().contains("LOCATION_ANOMALY"));
    }

    @Test
    void shouldReturnHighForLargeTransactionAndLocationAnomaly() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 15000.0, Instant.now(), "Dubai");

        RiskScore score = engine.evaluate(transaction, 1, "Delhi",
                Instant.now().minusSeconds(2).toEpochMilli());

        assertEquals(80, score.totalScore());
        assertEquals(RiskLevel.HIGH, score.riskLevel());
        assertTrue(score.triggeredRules().contains("LARGE_TRANSACTION"));
        assertTrue(score.triggeredRules().contains("LOCATION_ANOMALY"));
    }

    @Test
    void shouldReturnLowForRapidTransactions() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 500.0, Instant.now(), "Delhi");

        RiskScore score = engine.evaluate(transaction, 5, "Delhi",
                Instant.now().minusSeconds(30).toEpochMilli());

        assertEquals(20, score.totalScore());
        assertEquals(RiskLevel.LOW, score.riskLevel());
        assertTrue(score.triggeredRules().contains("RAPID_TRANSACTIONS"));
    }

    @Test
    void shouldReturnHighForAllRulesTriggered() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "user1", 15000.0, Instant.now(), "Dubai");

        RiskScore score = engine.evaluate(transaction, 5, "Delhi",
                Instant.now().minusSeconds(2).toEpochMilli());

        assertEquals(100, score.totalScore());
        assertEquals(RiskLevel.HIGH, score.riskLevel());
        assertEquals(3, score.triggeredRules().size());
    }
}