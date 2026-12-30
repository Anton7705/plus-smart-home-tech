package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;

@Entity
@Table(name = "actions")
@SecondaryTable(name = "scenario_actions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "action_id"))
public class Action {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_actions", name = "scenario_id")
    private Scenario scenario;
    @Column(table = "scenario_actions", name = "sensor_id")
    private String sensorId;
    @Enumerated(EnumType.STRING)
    private ActionTypeAvro type;
    private Integer value;

    protected Action() {
    }

    Action(Scenario scenario, DeviceActionAvro action) {
        this.scenario = scenario;
        sensorId = action.getSensorId();
        type = action.getType();
        value = action.getValue();
    }

    String getSensorId() {
        return sensorId;
    }

    ActionTypeAvro getType() {
        return type;
    }

    Integer getValue() {
        return value;
    }
}
