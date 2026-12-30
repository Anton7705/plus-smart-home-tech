package ru.yandex.practicum.aggregator;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

@Component
final class AggregationStarter {
    private final AggregatorProperties properties;
    private final SnapshotService snapshots;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile Consumer<String, SensorEventAvro> consumer;
    private volatile boolean stopping;

    AggregationStarter(AggregatorProperties properties, SnapshotService snapshots) {
        this.properties = properties;
        this.snapshots = snapshots;
    }

    void start() throws ExecutionException, InterruptedException {
        try (var input = new KafkaConsumer<String, SensorEventAvro>(new HashMap<>(properties.consumer()));
             var output = new KafkaProducer<String, SensorsSnapshotAvro>(new HashMap<>(properties.producer()))) {
            consumer = input;
            input.subscribe(List.of(properties.sensorTopic()));
            try {
                while (!stopping) {
                    processBatch(input, output);
                }
            } catch (WakeupException e) {
                if (!stopping) {
                    throw e;
                }
            } finally {
                output.flush();
            }
        } finally {
            stopped.countDown();
        }
    }

    void processBatch(Consumer<String, SensorEventAvro> input, Producer<String, SensorsSnapshotAvro> output)
            throws ExecutionException, InterruptedException {
        var records = input.poll(properties.pollTimeout());
        if (records.isEmpty()) {
            return;
        }

        List<Future<RecordMetadata>> deliveries = new ArrayList<>();
        for (var record : records) {
            snapshots.updateState(record.value()).ifPresent(snapshot ->
                    deliveries.add(output.send(new ProducerRecord<>(
                            properties.snapshotTopic(), snapshot.getHubId(), snapshot))));
        }
        // Commit only after Kafka has acknowledged every changed snapshot in this poll.
        for (var delivery : deliveries) {
            delivery.get();
        }
        try {
            input.commitSync();
        } catch (WakeupException e) {
            if (!stopping) {
                throw e;
            }
            input.commitSync();
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        stopping = true;
        if (consumer != null && stopped.getCount() != 0) {
            consumer.wakeup();
            stopped.await();
        }
    }
}
