package com.example.fraud_detection_system.rules;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class LocationRuleTest {

    private LocationRule rule;

    @BeforeEach
    void setUp() {
        rule = new LocationRule();
    }

    @Test
    void shouldFlagImpossibleTravel() {
        long now = System.currentTimeMillis();
        long twoMinutesAgo = now - (2 * 60 * 1000);

        assertTrue(rule.isImpossibleTravel("Delhi", "Dubai", twoMinutesAgo, now));
    }

    @Test
    void shouldNotFlagSameLocation() {
        long now = System.currentTimeMillis();
        long oneMinuteAgo = now - (60 * 1000);

        assertFalse(rule.isImpossibleTravel("Delhi", "Delhi", oneMinuteAgo, now));
    }

    @Test
    void shouldNotFlagRealisticTravel() {
        long now = System.currentTimeMillis();
        long threeHoursAgo = now - (3 * 60 * 60 * 1000);

        assertFalse(rule.isImpossibleTravel("Delhi", "Mumbai", threeHoursAgo, now));
    }

    @Test
    void shouldNotFlagUnknownCity() {
        long now = System.currentTimeMillis();
        long oneMinuteAgo = now - (60 * 1000);

        assertFalse(rule.isImpossibleTravel("Delhi", "UnknownCity", oneMinuteAgo, now));
    }
}