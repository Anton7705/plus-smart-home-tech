package ru.yandex.practicum.aggregator;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties("aggregator")
record AggregatorProperties(String sensorTopic, String snapshotTopic, Duration pollTimeout,
                            Map<String, String> consumer, Map<String, String> producer) {
}
