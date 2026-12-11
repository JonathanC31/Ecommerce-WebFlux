package com.ecommerce.webflux.events;

import com.ecommerce.webflux.model.events.OperacionEvento;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Component
public class OperacionSseSinkAdapter implements OperacionStreamGateway {

    private final Sinks.Many<OperacionEvento> sink = Sinks.many().multicast().directBestEffort();

    @Override
    public void emitir(String tipo, String id, Object data) {
        if (tipo != null && data != null) {
            sink.tryEmitNext(new OperacionEvento(tipo, id, data));
        }
    }

    @Override
    public Flux<OperacionEvento> suscribirse() {
        return sink.asFlux();
    }
}
