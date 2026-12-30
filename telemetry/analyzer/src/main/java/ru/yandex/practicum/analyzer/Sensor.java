package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "sensors")
public class Sensor {
    @Id
    private String id;
    private String hubId;

    protected Sensor() {
    }

    Sensor(String id, String hubId) {
        this.id = id;
        this.hubId = hubId;
    }
}
