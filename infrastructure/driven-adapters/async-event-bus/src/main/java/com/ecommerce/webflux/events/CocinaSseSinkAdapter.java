package com.ecommerce.webflux.events;

import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.gateways.CocinaStreamGateway;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Component
public class CocinaSseSinkAdapter implements CocinaStreamGateway {

    private final Sinks.Many<Pedido> sink = Sinks.many().multicast().directBestEffort();

    @Override
    public void emitirActualizacionCocina(Pedido pedido) {
        if (pedido != null) {
            sink.tryEmitNext(pedido);
        }
    }

    @Override
    public Flux<Pedido> suscribirseActualizaciones() {
        return sink.asFlux();
    }
}
