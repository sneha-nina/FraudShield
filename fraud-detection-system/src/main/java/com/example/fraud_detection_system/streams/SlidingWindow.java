package com.example.fraud_detection_system.streams;

import java.util.Arrays;
import java.util.stream.Collectors;

public final class SlidingWindow {
    public static String add(String stored, long now, long windowMs) {
        String kept = stored == null ? "" : Arrays.stream(stored.split(","))
                                            .filter(t -> now - Long.parseLong(t) <= windowMs)
                                            .map(t -> t + ",")
                                            .collect(Collectors.joining());
        return kept + now;
    }

    public static int count(String window) {
        return window.split(",").length;
    }
}