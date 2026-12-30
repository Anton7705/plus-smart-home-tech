package ru.yandex.practicum.analyzer;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

@Component
class AnalyzerConsumers implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(AnalyzerConsumers.class);
    private final AnalyzerProperties properties;
    private final HubEventProcessor hubs;
    private final SnapshotProcessor snapshots;
    private final ExecutorService workers = Executors.newFixedThreadPool(2);

    AnalyzerConsumers(AnalyzerProperties properties, HubEventProcessor hubs, SnapshotProcessor snapshots) {
        this.properties = properties;
        this.hubs = hubs;
        this.snapshots = snapshots;
    }

    @Override
    public void run(ApplicationArguments args) {
        workers.execute(() -> consume(properties.hubs(), hubs::process));
        workers.execute(() -> consume(properties.snapshots(), snapshots::process));
    }

    private <T> void consume(AnalyzerProperties.Input input, Consumer<T> handler) {
        while (!workers.isShutdown()) {
            try (var consumer = new KafkaConsumer<String, T>(new HashMap<>(input.properties()))) {
                consumer.subscribe(List.of(input.topic()));
                while (!workers.isShutdown()) {
                    var records = consumer.poll(properties.pollTimeout());
                    for (var record : records) {
                        if (workers.isShutdown()) {
                            return;
                        }
                        handler.accept(record.value());
                        var partition = new TopicPartition(record.topic(), record.partition());
                        consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                    }
                }
            } catch (RuntimeException e) {
                log.error("Restarting consumer for {} from the last committed offset", input.topic(), e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @PreDestroy
    void stop() {
        workers.close();
    }
}
