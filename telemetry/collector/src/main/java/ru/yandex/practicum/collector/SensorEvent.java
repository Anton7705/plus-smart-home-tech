package ru.yandex.practicum.collector;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SensorEvent.Climate.class, name = "CLIMATE_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.Light.class, name = "LIGHT_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.Motion.class, name = "MOTION_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.SwitchState.class, name = "SWITCH_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.Temperature.class, name = "TEMPERATURE_SENSOR_EVENT")
})
public sealed interface SensorEvent {
    String id();

    String hubId();

    Instant timestamp();

    default SensorEventAvro toAvro() {
        Instant occurredAt = timestamp() == null ? Instant.now() : timestamp();
        return new SensorEventAvro(id(), hubId(), occurredAt, payload(occurredAt));
    }

    SpecificRecord payload(Instant occurredAt);

    record Climate(@NotBlank String id, @NotBlank String hubId, Instant timestamp,
                   @NotNull Integer temperatureC, @NotNull Integer humidity,
                   @NotNull Integer co2Level) implements SensorEvent {
        @Override
        public ClimateSensorAvro payload(Instant occurredAt) {
            return new ClimateSensorAvro(temperatureC, humidity, co2Level);
        }
    }

    record Light(@NotBlank String id, @NotBlank String hubId, Instant timestamp,
                 @NotNull Integer linkQuality, @NotNull Integer luminosity) implements SensorEvent {
        @Override
        public LightSensorAvro payload(Instant occurredAt) {
            return new LightSensorAvro(linkQuality, luminosity);
        }
    }

    record Motion(@NotBlank String id, @NotBlank String hubId, Instant timestamp,
                  @NotNull Integer linkQuality, @NotNull Boolean motion,
                  @NotNull Integer voltage) implements SensorEvent {
        @Override
        public MotionSensorAvro payload(Instant occurredAt) {
            return new MotionSensorAvro(linkQuality, motion, voltage);
        }
    }

    record SwitchState(@NotBlank String id, @NotBlank String hubId, Instant timestamp,
                       @NotNull Boolean state) implements SensorEvent {
        @Override
        public SwitchSensorAvro payload(Instant occurredAt) {
            return new SwitchSensorAvro(state);
        }
    }

    record Temperature(@NotBlank String id, @NotBlank String hubId, Instant timestamp,
                       @NotNull Integer temperatureC, @NotNull Integer temperatureF) implements SensorEvent {
        @Override
        public TemperatureSensorAvro payload(Instant occurredAt) {
            return new TemperatureSensorAvro(temperatureC, temperatureF, id, hubId, occurredAt);
        }
    }
}
