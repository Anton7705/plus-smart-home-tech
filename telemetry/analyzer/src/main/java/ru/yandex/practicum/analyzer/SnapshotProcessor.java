package ru.yandex.practicum.analyzer;

import com.google.protobuf.Timestamp;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Service
class SnapshotProcessor {
    private final ScenarioRepository scenarios;
    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub hubRouter;

    SnapshotProcessor(ScenarioRepository scenarios) {
        this.scenarios = scenarios;
    }

    void process(SensorsSnapshotAvro snapshot) {
        String hubId = snapshot.getHubId();
        scenarios.findByHubId(hubId).stream()
                .filter(s -> !s.getConditions().isEmpty())
                .filter(s -> s.getConditions().stream().allMatch(c -> c.matches(snapshot)))
                .forEach(s -> s.getActions().forEach(action -> send(hubId, s.getName(), action)));
    }

    private void send(String hubId, String name, Action action) {
        var command = DeviceActionProto.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            command.setValue(action.getValue());
        }
        Instant now = Instant.now();
        var request = DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(name)
                .setAction(command)
                .setTimestamp(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()))
                .build();
        hubRouter.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(request);
    }
}
