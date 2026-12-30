package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.Optional;

interface SensorRepository extends JpaRepository<Sensor, String> {
    Optional<Sensor> findByIdAndHubId(String id, String hubId);

    long countByHubIdAndIdIn(String hubId, Collection<String> ids);
}
