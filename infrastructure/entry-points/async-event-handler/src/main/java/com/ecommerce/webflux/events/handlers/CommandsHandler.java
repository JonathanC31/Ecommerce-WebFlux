package com.ecommerce.webflux.events.handlers;

import lombok.RequiredArgsConstructor;
import org.reactivecommons.async.impl.config.annotations.EnableCommandListeners;
import reactor.core.publisher.Mono;
import lombok.extern.java.Log;
import java.util.logging.Level;
import io.cloudevents.CloudEvent;

@Log
@RequiredArgsConstructor
@EnableCommandListeners
public class CommandsHandler {
//    private final SampleUseCase sampleUseCase;

    public Mono<Void> handleCommandA(CloudEvent command) {
        log.log(Level.INFO, "Command received: {0} -> {1}", new Object[]{command.getType(), command.getData()}); // TODO: Remove this line
//        return sampleUseCase.doSomething(command.getData());
        return Mono.empty();
    }

}
