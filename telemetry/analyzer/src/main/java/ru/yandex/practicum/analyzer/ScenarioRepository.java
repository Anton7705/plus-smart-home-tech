package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;

interface ScenarioRepository extends JpaRepository<Scenario, Long> {
    @EntityGraph(attributePaths = {"conditions", "actions"})
    List<Scenario> findByHubId(String hubId);

    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Query("""
            select s from Scenario s where s.hubId = :hubId and
            (exists (select c from Condition c where c.scenario = s and c.sensorId = :sensorId)
            or exists (select a from Action a where a.scenario = s and a.sensorId = :sensorId))
            """)
    List<Scenario> findBySensor(String hubId, String sensorId);
}
