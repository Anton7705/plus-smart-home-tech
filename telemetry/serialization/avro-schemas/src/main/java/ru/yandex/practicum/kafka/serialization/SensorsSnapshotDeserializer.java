package ru.yandex.practicum.kafka.serialization;

import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

public final class SensorsSnapshotDeserializer extends BaseAvroDeserializer<SensorsSnapshotAvro> {
    public SensorsSnapshotDeserializer() {
        super(SensorsSnapshotAvro.getClassSchema());
    }
}
