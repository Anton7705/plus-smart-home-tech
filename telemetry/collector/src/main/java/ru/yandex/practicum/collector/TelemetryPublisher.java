package ru.yandex.practicum.collector;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;

@Service
final class TelemetryPublisher {
    private final Producer<String, SpecificRecord> kafka;
    private final String sensorTopic;
    private final String hubTopic;

    TelemetryPublisher(Producer<String, SpecificRecord> kafka,
                       @Value("${collector.topics.sensors}") String sensorTopic,
                       @Value("${collector.topics.hubs}") String hubTopic) {
        this.kafka = kafka;
        this.sensorTopic = sensorTopic;
        this.hubTopic = hubTopic;
    }

    CompletableFuture<Void> publish(SensorEventAvro event) {
        return send(sensorTopic, event.getHubId(), event);
    }

    CompletableFuture<Void> publish(HubEventAvro event) {
        return send(hubTopic, event.getHubId(), event);
    }

    private CompletableFuture<Void> send(String topic, String hubId, SpecificRecord event) {
        var delivery = new CompletableFuture<Void>();
        try {
            kafka.send(new ProducerRecord<>(topic, hubId, event), (metadata, failure) -> {
                if (failure == null) {
                    delivery.complete(null);
                } else {
                    delivery.completeExceptionally(failure);
                }
            });
            return delivery;
        } catch (KafkaException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
