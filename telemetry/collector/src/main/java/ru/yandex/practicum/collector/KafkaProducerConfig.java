package ru.yandex.practicum.collector;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
class KafkaProducerConfig {
    @Bean
    @ConfigurationProperties("collector.kafka")
    Map<String, String> producerProperties() {
        return new HashMap<>();
    }

    @Bean(destroyMethod = "close")
    Producer<String, SpecificRecord> kafkaProducer() {
        return new KafkaProducer<>(new HashMap<>(producerProperties()));
    }
}
