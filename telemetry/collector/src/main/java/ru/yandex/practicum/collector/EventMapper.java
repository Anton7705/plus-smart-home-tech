package ru.yandex.practicum.collector;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

final class EventMapper {
    private EventMapper() {
    }

    static SensorEventAvro toAvro(SensorEventProto event) {
        String id = required(event.getId());
        String hubId = required(event.getHubId());
        Instant time = event.hasTimestamp() ? timestamp(event.getTimestamp()) : Instant.now();
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case CLIMATE_SENSOR -> {
                var data = event.getClimateSensor();
                yield new ClimateSensorAvro(data.getTemperatureC(), data.getHumidity(), data.getCo2Level());
            }
            case LIGHT_SENSOR -> {
                var data = event.getLightSensor();
                yield new LightSensorAvro(data.getLinkQuality(), data.getLuminosity());
            }
            case MOTION_SENSOR -> {
                var data = event.getMotionSensor();
                yield new MotionSensorAvro(data.getLinkQuality(), data.getMotion(), data.getVoltage());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case TEMPERATURE_SENSOR -> {
                var data = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(data.getTemperatureC(), data.getTemperatureF(), id, hubId, time);
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Missing sensor payload");
        };
        return new SensorEventAvro(id, hubId, time, payload);
    }

    static HubEventAvro toAvro(HubEventProto event) {
        String hubId = required(event.getHubId());
        Instant time = event.hasTimestamp() ? timestamp(event.getTimestamp()) : Instant.now();
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                var device = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(required(device.getId()), DeviceTypeAvro.valueOf(device.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(required(event.getDeviceRemoved().getId()));
            case SCENARIO_ADDED -> {
                var scenario = event.getScenarioAdded();
                if (scenario.getConditionCount() == 0 || scenario.getActionCount() == 0) {
                    throw new IllegalArgumentException("Scenario requires conditions and actions");
                }
                yield new ScenarioAddedEventAvro(required(scenario.getName()),
                        scenario.getConditionList().stream().map(EventMapper::condition).toList(),
                        scenario.getActionList().stream().map(EventMapper::action).toList());
            }
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(required(event.getScenarioRemoved().getName()));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Missing hub payload");
        };
        return new HubEventAvro(hubId, time, payload);
    }

    private static ScenarioConditionAvro condition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(required(condition.getSensorId()),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private static DeviceActionAvro action(DeviceActionProto action) {
        var type = ActionTypeAvro.valueOf(action.getType().name());
        if (type == ActionTypeAvro.SET_VALUE && !action.hasValue()) {
            throw new IllegalArgumentException("SET_VALUE requires a value");
        }
        return new DeviceActionAvro(required(action.getSensorId()), type, action.hasValue() ? action.getValue() : null);
    }

    private static Instant timestamp(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private static String required(String value) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Missing identifier or name");
        }
        return value;
    }
}
