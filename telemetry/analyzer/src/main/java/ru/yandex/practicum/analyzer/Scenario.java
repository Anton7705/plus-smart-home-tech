package ru.yandex.practicum.analyzer;

import jakarta.persistence.*;

import java.util.LinkedHashSet;
import java.util.Set;

@Entity
@Table(name = "scenarios")
public class Scenario {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String hubId;
    private String name;

    @OneToMany(mappedBy = "scenario", cascade = CascadeType.ALL, orphanRemoval = true)
    private Set<Condition> conditions = new LinkedHashSet<>();

    @OneToMany(mappedBy = "scenario", cascade = CascadeType.ALL, orphanRemoval = true)
    @OrderBy("id")
    private Set<Action> actions = new LinkedHashSet<>();

    protected Scenario() {
    }

    Scenario(String hubId, String name) {
        this.hubId = hubId;
        this.name = name;
    }

    String getName() {
        return name;
    }

    Set<Condition> getConditions() {
        return conditions;
    }

    Set<Action> getActions() {
        return actions;
    }
}
