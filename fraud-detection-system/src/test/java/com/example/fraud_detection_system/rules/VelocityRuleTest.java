package com.example.fraud_detection_system.rules;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class VelocityRuleTest {

    private VelocityRule rule;

    @BeforeEach
    void setUp() {
        rule = new VelocityRule(5);
    }

    @Test
    void shouldNotFlagCountBelowThreshold() {
        assertFalse(rule.isFraudulent(4));
    }

    @Test
    void shouldFlagCountEqualToThreshold() {
        assertTrue(rule.isFraudulent(5));
    }

    @Test
    void shouldFlagCountAboveThreshold() {
        assertTrue(rule.isFraudulent(6));
    }
}