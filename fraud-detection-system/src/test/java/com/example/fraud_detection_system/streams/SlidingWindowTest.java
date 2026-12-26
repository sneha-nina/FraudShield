package com.example.fraud_detection_system.streams;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SlidingWindowTest {

    @Test
    void dropsTransactionsOlderThanTheWindow() {
        String window = null;
        for (int i = 0; i < 5; i++) {
            window = SlidingWindow.add(window, i * 50_000L, 60_000L);
        }
        assertEquals(2, SlidingWindow.count(window));
    }
}