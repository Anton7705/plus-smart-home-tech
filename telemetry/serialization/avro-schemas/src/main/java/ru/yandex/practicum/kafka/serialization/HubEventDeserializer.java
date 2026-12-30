package ru.yandex.practicum.kafka.serialization;

import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

public final class HubEventDeserializer extends BaseAvroDeserializer<HubEventAvro> {
    public HubEventDeserializer() {
        super(HubEventAvro.getClassSchema());
    }
}
