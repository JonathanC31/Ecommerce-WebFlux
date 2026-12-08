package com.ecommerce.webflux.events.handlers;

import lombok.RequiredArgsConstructor;
import org.reactivecommons.async.impl.config.annotations.EnableNotificationListener;
import reactor.core.publisher.Mono;
import lombok.extern.java.Log;
import java.util.logging.Level;
import io.cloudevents.CloudEvent;

@Log
@RequiredArgsConstructor
@EnableNotificationListener
public class NotificationsHandler {
//    private final SampleUseCase sampleUseCase;

    public Mono<Void> handleNotificationA(CloudEvent event) {
        log.log(Level.INFO, "Event received: {0} -> {1}", new Object[]{event.getType(), event.getData()}); // TODO: Remove this line
//        return sampleUseCase.doSomething(event.getData());
        return Mono.empty();
    }

}
