package ru.yandex.practicum.collector;

import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.serialization.BinaryAvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.io.IOException;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class BinaryAvroSerializerTest {
    @Test
    void temperaturePayloadMatchesHubRouterSchema() throws IOException {
        Instant timestamp = Instant.parse("2025-01-02T12:00:00Z");
        var event = new SensorEventAvro("temperature-1", "hub-1", timestamp,
                new TemperatureSensorAvro(-20, -4));

        byte[] bytes = new BinaryAvroSerializer().serialize("telemetry.sensors.v1", event);
        var decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        var reader = new SpecificDatumReader<>(SensorEventAvro.class);
        assertThat(reader.read(null, decoder)).isEqualTo(event);
        assertThat(decoder.isEnd()).isTrue();

        var routerDecoder = DecoderFactory.get().binaryDecoder(bytes, null);
        assertThat(routerDecoder.readString()).isEqualTo("temperature-1");
        assertThat(routerDecoder.readString()).isEqualTo("hub-1");
        assertThat(routerDecoder.readLong()).isEqualTo(timestamp.toEpochMilli());
        assertThat(routerDecoder.readIndex()).isEqualTo(4);
        assertThat(routerDecoder.readInt()).isEqualTo(-20);
        assertThat(routerDecoder.readInt()).isEqualTo(-4);
        assertThat(routerDecoder.isEnd()).isTrue();
    }
}
