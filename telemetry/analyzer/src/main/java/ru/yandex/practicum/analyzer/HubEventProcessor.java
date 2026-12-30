package ru.yandex.practicum.analyzer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.stream.Collectors;
import java.util.stream.Stream;

@Service
class HubEventProcessor {
    private static final Logger log = LoggerFactory.getLogger(HubEventProcessor.class);
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;

    HubEventProcessor(SensorRepository sensors, ScenarioRepository scenarios) {
        this.sensors = sensors;
        this.scenarios = scenarios;
    }

    @Transactional
    public void process(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro device -> {
                if (!sensors.existsById(device.getId())) {
                    sensors.save(new Sensor(device.getId(), hubId));
                }
            }
            case DeviceRemovedEventAvro device -> sensors.findByIdAndHubId(device.getId(), hubId)
                    .ifPresent(sensor -> {
                        scenarios.deleteAll(scenarios.findBySensor(hubId, device.getId()));
                        scenarios.flush();
                        sensors.delete(sensor);
                    });
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed -> scenarios.findByHubIdAndName(hubId, removed.getName())
                    .ifPresent(scenarios::delete);
            default -> throw new IllegalArgumentException("Unknown hub event");
        }
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        var ids = Stream.concat(event.getConditions().stream().map(ScenarioConditionAvro::getSensorId),
                event.getActions().stream().map(DeviceActionAvro::getSensorId)).collect(Collectors.toSet());
        if (event.getConditions().isEmpty() || event.getActions().isEmpty()
                || sensors.countByHubIdAndIdIn(hubId, ids) != ids.size()) {
            log.warn("Ignoring incomplete scenario {} for hub {}", event.getName(), hubId);
            return;
        }

        var scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> new Scenario(hubId, event.getName()));
        scenario.getConditions().clear();
        scenario.getActions().clear();
        event.getConditions().forEach(c -> scenario.getConditions().add(new Condition(scenario, c)));
        event.getActions().forEach(a -> scenario.getActions().add(new Action(scenario, a)));
        scenarios.save(scenario);
    }
}
