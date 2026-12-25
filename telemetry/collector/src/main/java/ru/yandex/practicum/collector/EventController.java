package ru.yandex.practicum.collector;

import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping(path = "/events", consumes = MediaType.APPLICATION_JSON_VALUE)
public class EventController {
    private final TelemetryPublisher publisher;

    EventController(TelemetryPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/sensors")
    public CompletableFuture<ResponseEntity<Void>> sensor(@Valid @RequestBody SensorEvent event) {
        return publisher.publish(event).thenApply(delivered -> ResponseEntity.ok().build());
    }

    @PostMapping("/hubs")
    public CompletableFuture<ResponseEntity<Void>> hub(@Valid @RequestBody HubEvent event) {
        return publisher.publish(event).thenApply(delivered -> ResponseEntity.ok().build());
    }
}
