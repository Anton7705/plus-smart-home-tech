package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;

interface ConditionRepository extends JpaRepository<Condition, Long> {
}
