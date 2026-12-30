package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Entity
@Table(name = "conditions")
@SecondaryTable(name = "scenario_conditions", pkJoinColumns = @PrimaryKeyJoinColumn(name = "condition_id"))
public class Condition {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(table = "scenario_conditions", name = "scenario_id")
    private Scenario scenario;
    @Column(table = "scenario_conditions", name = "sensor_id")
    private String sensorId;
    @Enumerated(EnumType.STRING)
    private ConditionTypeAvro type;
    @Enumerated(EnumType.STRING)
    private ConditionOperationAvro operation;
    private Integer value;

    protected Condition() {
    }

    Condition(Scenario scenario, ScenarioConditionAvro condition) {
        this.scenario = scenario;
        sensorId = condition.getSensorId();
        type = condition.getType();
        operation = condition.getOperation();
        value = condition.getValue() instanceof Boolean flag ? Integer.valueOf(flag ? 1 : 0)
                : (Integer) condition.getValue();
    }

    boolean matches(SensorsSnapshotAvro snapshot) {
        var state = snapshot.getSensorsState().get(sensorId);
        if (state == null || value == null) {
            return false;
        }
        Object data = state.getData();
        Integer reading = switch (type) {
            case MOTION -> data instanceof MotionSensorAvro motion ? (motion.getMotion() ? 1 : 0) : null;
            case SWITCH -> data instanceof SwitchSensorAvro device ? (device.getState() ? 1 : 0) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro light ? light.getLuminosity() : null;
            case CO2LEVEL -> data instanceof ClimateSensorAvro climate ? climate.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro climate ? climate.getHumidity() : null;
            case TEMPERATURE -> switch (data) {
                case ClimateSensorAvro climate -> climate.getTemperatureC();
                case TemperatureSensorAvro temperature -> temperature.getTemperatureC();
                default -> null;
            };
        };
        return reading != null && switch (operation) {
            case EQUALS -> reading.equals(value);
            case GREATER_THAN -> reading > value;
            case LOWER_THAN -> reading < value;
        };
    }
}
