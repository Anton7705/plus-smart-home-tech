package ru.yandex.practicum.collector;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MockMvc;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
@Import(TelemetryPublisher.class)
class EventControllerTest {
    private static final String SENSOR_TOPIC = "telemetry.sensors.v1";
    private static final String HUB_TOPIC = "telemetry.hubs.v1";
    private static final String HUB = "hub-1";
    private static final String SWITCH_EVENT = """
            {"type":"SWITCH_SENSOR_EVENT","id":"switch-1","hubId":"hub-1",
             "timestamp":"2025-01-02T12:00:00Z","state":false}
            """;

    @Autowired
    MockMvc mvc;

    @MockBean
    KafkaTemplate<String, SpecificRecord> kafka;

    @Test
    void confirmsSensorEventOnceKafkaAcknowledgesIt() throws Exception {
        var acknowledgement = new CompletableFuture<SendResult<String, SpecificRecord>>();
        when(kafka.send(eq(SENSOR_TOPIC), eq(HUB), any())).thenReturn(acknowledgement);

        var pending = mvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON).content(SWITCH_EVENT))
                .andExpect(request().asyncStarted()).andReturn();
        assertThat(pending.getResponse().isCommitted()).isFalse();

        var saved = ArgumentCaptor.forClass(SpecificRecord.class);
        verify(kafka).send(eq(SENSOR_TOPIC), eq(HUB), saved.capture());
        assertThat(saved.getValue()).isEqualTo(new SensorEventAvro(
                "switch-1", HUB, Instant.parse("2025-01-02T12:00:00Z"), new SwitchSensorAvro(false)));

        acknowledgement.complete(null);
        mvc.perform(asyncDispatch(pending)).andExpect(status().isOk());
    }

    @Test
    void preservesAlternativeConditionTypesAndOptionalActionValue() throws Exception {
        when(kafka.send(eq(HUB_TOPIC), eq(HUB), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        var pending = mvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content("""
                        {"type":"SCENARIO_ADDED","hubId":"hub-1","name":"Ночной свет",
                         "conditions":[
                           {"sensorId":"motion-1","type":"MOTION","operation":"EQUALS","value":false},
                           {"sensorId":"light-1","type":"LUMINOSITY","operation":"LOWER_THAN","value":25},
                           {"sensorId":"switch-1","type":"SWITCH","operation":"EQUALS"}],
                         "actions":[{"sensorId":"lamp-1","type":"ACTIVATE"}]}
                        """))
                .andExpect(request().asyncStarted()).andReturn();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isOk());

        var saved = ArgumentCaptor.forClass(SpecificRecord.class);
        verify(kafka).send(eq(HUB_TOPIC), eq(HUB), saved.capture());
        var envelope = (HubEventAvro) saved.getValue();
        var scenario = (ScenarioAddedEventAvro) envelope.getPayload();
        assertThat(envelope.getTimestamp()).isNotNull();
        assertThat(scenario.getConditions()).extracting(condition -> condition.getValue())
                .containsExactly(false, 25, null);
        assertThat(scenario.getActions()).singleElement().satisfies(action -> {
            assertThat(action.getType()).isEqualTo(ActionTypeAvro.ACTIVATE);
            assertThat(action.getValue()).isNull();
        });
    }

    @ParameterizedTest
    @CsvSource({"DEVICE_REMOVED,id", "SCENARIO_REMOVED,name"})
    void routesRemovalEventsToTheHubTopic(String type, String entityField) throws Exception {
        when(kafka.send(eq(HUB_TOPIC), eq(HUB), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        String json = """
                {"type":"%s","hubId":"hub-1","timestamp":"2025-01-02T12:00:00Z","%s":"removed"}
                """.formatted(type, entityField);
        var pending = mvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(request().asyncStarted()).andReturn();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isOk());

        var saved = ArgumentCaptor.forClass(SpecificRecord.class);
        verify(kafka).send(eq(HUB_TOPIC), eq(HUB), saved.capture());
        SpecificRecord removed = type.equals("DEVICE_REMOVED")
                ? new DeviceRemovedEventAvro("removed")
                : new ScenarioRemovedEventAvro("removed");
        assertThat(saved.getValue()).isEqualTo(new HubEventAvro(
                HUB, Instant.parse("2025-01-02T12:00:00Z"), removed));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            """
            {"type":"OTHER","id":"switch-1","hubId":"hub-1","state":false}
            """,
            """
            {"type":"SWITCH_SENSOR_EVENT","id":"switch-1","hubId":"hub-1"}
            """,
            """
            {"type":"MOTION_SENSOR_EVENT","id":" ","hubId":"hub-1","linkQuality":0,"motion":false,"voltage":0}
            """
    })
    void rejectsInvalidSensorRequestsBeforePublishing(String json) throws Exception {
        mvc.perform(post("/events/sensors").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isBadRequest());
        verify(kafka, never()).send(anyString(), anyString(), any());
    }

    @Test
    void rejectsInvalidNestedConditionBeforePublishing() throws Exception {
        mvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content("""
                        {"type":"SCENARIO_ADDED","hubId":"hub-1","name":"Ночной свет",
                         "conditions":[{"sensorId":"motion-1","type":"MOTION","operation":"EQUALS","value":"yes"}],
                         "actions":[{"sensorId":"lamp-1","type":"ACTIVATE"}]}
                        """))
                .andExpect(status().isBadRequest());
        verify(kafka, never()).send(anyString(), anyString(), any());
    }

    @Test
    void returnsUnavailableWhenKafkaCannotConfirmDelivery() throws Exception {
        when(kafka.send(eq(SENSOR_TOPIC), eq(HUB), any()))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("Kafka delivery timed out")));

        var pending = mvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON).content(SWITCH_EVENT))
                .andExpect(request().asyncStarted()).andReturn();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isServiceUnavailable());
    }
}
