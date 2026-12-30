package ru.yandex.practicum.aggregator;

import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Service
final class SnapshotService {
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        var snapshot = snapshots.computeIfAbsent(event.getHubId(),
                hub -> new SensorsSnapshotAvro(hub, event.getTimestamp(), new HashMap<>()));
        var states = snapshot.getSensorsState();
        var previous = states.get(event.getId());
        if (previous != null && (previous.getTimestamp().isAfter(event.getTimestamp())
                || previous.getData().equals(event.getPayload()))) {
            return Optional.empty();
        }

        states.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        snapshot.setTimestamp(event.getTimestamp());
        return Optional.of(snapshot);
    }
}
