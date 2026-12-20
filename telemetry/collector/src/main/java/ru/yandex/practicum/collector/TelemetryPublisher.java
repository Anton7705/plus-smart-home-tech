package ru.yandex.practicum.collector;

import org.apache.avro.specific.SpecificRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.concurrent.CompletableFuture;

@Service
final class TelemetryPublisher {
    private static final Logger log = LoggerFactory.getLogger(TelemetryPublisher.class);

    private final KafkaTemplate<String, SpecificRecord> kafka;
    private final String sensorTopic;
    private final String hubTopic;

    TelemetryPublisher(KafkaTemplate<String, SpecificRecord> kafka,
                       @Value("${collector.topics.sensors}") String sensorTopic,
                       @Value("${collector.topics.hubs}") String hubTopic) {
        this.kafka = kafka;
        this.sensorTopic = sensorTopic;
        this.hubTopic = hubTopic;
    }

    CompletableFuture<Void> publish(SensorEvent event) {
        return send(sensorTopic, event.hubId(), event.toAvro());
    }

    CompletableFuture<Void> publish(HubEvent event) {
        return send(hubTopic, event.hubId(), event.toAvro());
    }

    private CompletableFuture<Void> send(String topic, String hubId, SpecificRecord event) {
        try {
            return kafka.send(topic, hubId, event)
                    .handle((result, failure) -> {
                        if (failure != null) {
                            throw unavailable(topic, hubId, failure);
                        }
                        return null;
                    });
        } catch (org.apache.kafka.common.KafkaException | org.springframework.kafka.KafkaException failure) {
            throw unavailable(topic, hubId, failure);
        }
    }

    private ResponseStatusException unavailable(String topic, String hubId, Throwable failure) {
        log.warn("Kafka delivery failed for topic {} and hub {}", topic, hubId, failure);
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka delivery failed", failure);
    }
}
