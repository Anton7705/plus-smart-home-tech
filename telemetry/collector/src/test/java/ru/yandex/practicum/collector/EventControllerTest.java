package ru.yandex.practicum.collector;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.serialization.BinaryAvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

class EventControllerTest {
    private static final String HUB = "hub-1";
    private static final String ID = "sensor-1";
    private static final Instant TIME = Instant.parse("2025-01-02T12:00:00.123Z");
    private static final Timestamp TIMESTAMP = Timestamp.newBuilder()
            .setSeconds(TIME.getEpochSecond()).setNanos(TIME.getNano()).build();
    private static final String SENSORS = "telemetry.sensors.v1";
    private static final String HUBS = "telemetry.hubs.v1";

    private final MockProducer<String, SpecificRecord> kafka =
            new MockProducer<>(false, new StringSerializer(), new BinaryAvroSerializer());
    private final EventController controller = new EventController(new TelemetryPublisher(kafka, SENSORS, HUBS));
    private final StreamObserver<Empty> response = mock();

    private static SensorEventProto.Builder sensor() {
        return SensorEventProto.newBuilder().setId(ID).setHubId(HUB).setTimestamp(TIMESTAMP);
    }

    private static HubEventProto.Builder hub() {
        return HubEventProto.newBuilder().setHubId(HUB).setTimestamp(TIMESTAMP);
    }

    private static Stream<Arguments> sensors() {
        return Stream.of(
                Arguments.of(sensor().setSwitchSensor(SwitchSensorProto.newBuilder().setState(false)).build(),
                        new SwitchSensorAvro(false)),
                Arguments.of(sensor().setLightSensor(LightSensorProto.newBuilder()
                                .setLinkQuality(90).setLuminosity(17)).build(), new LightSensorAvro(90, 17)),
                Arguments.of(sensor().setMotionSensor(MotionSensorProto.newBuilder()
                                .setLinkQuality(20).setMotion(true).setVoltage(3)).build(),
                        new MotionSensorAvro(20, true, 3)),
                Arguments.of(sensor().setClimateSensor(ClimateSensorProto.newBuilder()
                                .setTemperatureC(21).setHumidity(60).setCo2Level(400)).build(),
                        new ClimateSensorAvro(21, 60, 400)),
                Arguments.of(sensor().setTemperatureSensor(TemperatureSensorProto.newBuilder()
                                .setTemperatureC(-20).setTemperatureF(-4)).build(),
                        new TemperatureSensorAvro(-20, -4)));
    }

    @ParameterizedTest
    @MethodSource("sensors")
    void publishesSensor(SensorEventProto event, SpecificRecord payload) {
        controller.collectSensorEvent(event, response);
        assertPublished(SENSORS, new SensorEventAvro(ID, HUB, TIME, payload));
    }

    private static Stream<Arguments> hubs() {
        return Stream.of(
                Arguments.of(hub().setDeviceAdded(DeviceAddedEventProto.newBuilder()
                                .setId(ID).setType(DeviceTypeProto.LIGHT_SENSOR)).build(),
                        new DeviceAddedEventAvro(ID, DeviceTypeAvro.LIGHT_SENSOR)),
                Arguments.of(hub().setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId(ID)).build(),
                        new DeviceRemovedEventAvro(ID)),
                Arguments.of(hub().setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("Light")).build(),
                        new ScenarioRemovedEventAvro("Light")));
    }

    @ParameterizedTest
    @MethodSource("hubs")
    void publishesHubEvent(HubEventProto event, SpecificRecord payload) {
        controller.collectHubEvent(event, response);
        assertPublished(HUBS, new HubEventAvro(HUB, TIME, payload));
    }

    @Test
    void preservesFalseZeroAndAbsentValues() {
        var condition = ScenarioConditionProto.newBuilder().setSensorId(ID);
        var action = DeviceActionProto.newBuilder().setSensorId(ID);
        var scenario = ScenarioAddedEventProto.newBuilder().setName("Light")
                .addCondition(condition.setBoolValue(false))
                .addCondition(condition.setType(ConditionTypeProto.LUMINOSITY).setIntValue(0))
                .addCondition(condition.clearValue())
                .addAction(action).addAction(action.setType(ActionTypeProto.SET_VALUE).setValue(0));
        controller.collectHubEvent(hub().setScenarioAdded(scenario).build(), response);

        var saved = (HubEventAvro) kafka.history().getFirst().value();
        var data = (ScenarioAddedEventAvro) saved.getPayload();
        assertThat(data.getName()).isEqualTo("Light");
        assertThat(data.getConditions()).extracting(c -> c.getValue()).containsExactly(false, 0, null);
        assertThat(data.getActions()).extracting(a -> a.getValue()).containsExactly(null, 0);
        assertPublished(HUBS, new HubEventAvro(HUB, TIME, data));
    }

    private void assertPublished(String topic, SpecificRecord value) {
        verifyNoInteractions(response);
        assertThat(kafka.history()).singleElement().satisfies(record -> {
            assertThat(record.topic()).isEqualTo(topic);
            assertThat(record.key()).isEqualTo(HUB);
            assertThat(record.value()).isEqualTo(value);
        });
        assertThat(kafka.completeNext()).isTrue();
        var order = inOrder(response);
        order.verify(response).onNext(Empty.getDefaultInstance());
        order.verify(response).onCompleted();
        verifyNoMoreInteractions(response);
    }

    @Test
    void rejectsMissingPayload() {
        controller.collectSensorEvent(sensor().build(), response);
        assertThat(kafka.history()).isEmpty();
        verify(response).onError(argThat(e -> Status.fromThrowable(e).getCode() == Status.Code.INVALID_ARGUMENT));
        verifyNoMoreInteractions(response);
    }

    @Test
    void reportsFailedDelivery() {
        controller.collectHubEvent(hub().setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId(ID)).build(),
                response);
        kafka.errorNext(new TimeoutException("delivery timed out"));
        verify(response).onError(argThat(e -> Status.fromThrowable(e).getCode() == Status.Code.UNAVAILABLE));
        verifyNoMoreInteractions(response);
    }
}
