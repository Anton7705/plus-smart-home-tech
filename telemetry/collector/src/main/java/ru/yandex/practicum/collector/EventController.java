package ru.yandex.practicum.collector;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

@GrpcService
public class EventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private static final Logger log = LoggerFactory.getLogger(EventController.class);
    private final TelemetryPublisher publisher;

    EventController(TelemetryPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> response) {
        collect(() -> publisher.publish(EventMapper.toAvro(request)), response);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> response) {
        collect(() -> publisher.publish(EventMapper.toAvro(request)), response);
    }

    private void collect(Supplier<CompletableFuture<Void>> publish, StreamObserver<Empty> response) {
        try {
            publish.get().whenComplete((ignored, failure) -> {
                if (failure != null) {
                    log.warn("Kafka delivery failed", failure);
                    response.onError(Status.UNAVAILABLE.withDescription("Kafka delivery failed").asRuntimeException());
                } else {
                    response.onNext(Empty.getDefaultInstance());
                    response.onCompleted();
                }
            });
        } catch (IllegalArgumentException e) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (RuntimeException e) {
            log.error("Cannot collect event", e);
            response.onError(Status.INTERNAL.asRuntimeException());
        }
    }
}
