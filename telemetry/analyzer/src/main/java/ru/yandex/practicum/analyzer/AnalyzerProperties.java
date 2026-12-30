package ru.yandex.practicum.analyzer;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties("analyzer")
record AnalyzerProperties(Duration pollTimeout, Input hubs, Input snapshots) {
    record Input(String topic, Map<String, String> properties) {
    }
}
