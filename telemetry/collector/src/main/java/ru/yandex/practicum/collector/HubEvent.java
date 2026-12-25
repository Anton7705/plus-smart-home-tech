package ru.yandex.practicum.collector;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.time.Instant;
import java.util.List;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = HubEvent.DeviceAdded.class, name = "DEVICE_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.DeviceRemoved.class, name = "DEVICE_REMOVED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioAdded.class, name = "SCENARIO_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioRemoved.class, name = "SCENARIO_REMOVED")
})
public sealed interface HubEvent {
    String hubId();

    Instant timestamp();

    SpecificRecord payload();

    default HubEventAvro toAvro() {
        Instant occurredAt = timestamp() == null ? Instant.now() : timestamp();
        return new HubEventAvro(hubId(), occurredAt, payload());
    }

    record DeviceAdded(@NotBlank String hubId, Instant timestamp, @NotBlank String id,
                       @NotNull DeviceTypeAvro deviceType) implements HubEvent {
        @Override
        public DeviceAddedEventAvro payload() {
            return new DeviceAddedEventAvro(id, deviceType);
        }
    }

    record DeviceRemoved(@NotBlank String hubId, Instant timestamp,
                         @NotBlank String id) implements HubEvent {
        @Override
        public DeviceRemovedEventAvro payload() {
            return new DeviceRemovedEventAvro(id);
        }
    }

    record ScenarioAdded(@NotBlank String hubId, Instant timestamp, @NotBlank @Size(min = 3) String name,
                         @NotEmpty List<@NotNull @Valid Condition> conditions,
                         @NotEmpty List<@NotNull @Valid Action> actions) implements HubEvent {
        @Override
        public ScenarioAddedEventAvro payload() {
            return new ScenarioAddedEventAvro(name,
                    conditions.stream().map(Condition::toAvro).toList(),
                    actions.stream().map(Action::toAvro).toList());
        }
    }

    record ScenarioRemoved(@NotBlank String hubId, Instant timestamp,
                           @NotBlank @Size(min = 3) String name) implements HubEvent {
        @Override
        public ScenarioRemovedEventAvro payload() {
            return new ScenarioRemovedEventAvro(name);
        }
    }

    record Condition(@NotBlank String sensorId, @NotNull ConditionTypeAvro type,
                     @NotNull ConditionOperationAvro operation, JsonNode value) {
        @AssertTrue(message = "Condition value must be an integer, a boolean or null")
        public boolean isValueValid() {
            return value == null || value.isNull() || value.isBoolean()
                    || (value.isIntegralNumber() && value.canConvertToInt());
        }

        ScenarioConditionAvro toAvro() {
            if (value == null || value.isNull()) {
                return new ScenarioConditionAvro(sensorId, type, operation, null);
            }

            Object comparison = value.isBoolean() ? value.booleanValue() : value.intValue();
            return new ScenarioConditionAvro(sensorId, type, operation, comparison);
        }
    }

    record Action(@NotBlank String sensorId, @NotNull ActionTypeAvro type, Integer value) {
        @AssertTrue(message = "SET_VALUE requires an integer value")
        public boolean isValueValid() {
            return type != ActionTypeAvro.SET_VALUE || value != null;
        }

        DeviceActionAvro toAvro() {
            return new DeviceActionAvro(sensorId, type, value);
        }
    }
}
