package com.ecommerce.webflux.events;

import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.jackson.JsonCloudEventData;
import lombok.RequiredArgsConstructor;
import lombok.extern.java.Log;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.impl.config.annotations.EnableDomainEventBus;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.logging.Level;

import static reactor.core.publisher.Mono.from;

@Log
@RequiredArgsConstructor
@EnableDomainEventBus
public class ReactiveEventsGateway implements EventsGateway {
    public static final String SOME_EVENT_NAME = "some.event.name";
    public static final String SOME_NOTIFICATION_NAME = "some.broadcast.event.name";
    private static final URI EVENT_SOURCE = URI.create("urn:ecommerce:webflux");

    private final DomainEventBus domainEventBus;
    private final JsonMapper mapper;

    @Override
    public Mono<Void> emit(Object event) {
        return emit(SOME_EVENT_NAME, event);
    }

    @Override
    public Mono<Void> emit(String eventType, Object event) {
        log.log(Level.INFO, "Publicando evento de dominio [{0}]", eventType);
        CloudEvent eventCloudEvent = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(EVENT_SOURCE)
                .withType(eventType)
                .withTime(OffsetDateTime.now())
                .withData("application/json", JsonCloudEventData.wrap(mapper.valueToTree(event)))
                .build();

        return from(domainEventBus.emit(eventCloudEvent));
    }

    @Override
    public Mono<Void> notify(Object event) {
        log.log(Level.INFO, "Publicando notificación broadcast [{0}]", SOME_NOTIFICATION_NAME);
        CloudEvent eventCloudEvent = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(EVENT_SOURCE)
                .withType(SOME_NOTIFICATION_NAME)
                .withTime(OffsetDateTime.now())
                .withData("application/json", JsonCloudEventData.wrap(mapper.valueToTree(event)))
                .build();

        return from(domainEventBus.emit(eventCloudEvent));
    }
}
