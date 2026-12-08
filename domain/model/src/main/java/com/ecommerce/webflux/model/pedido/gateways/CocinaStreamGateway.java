package com.ecommerce.webflux.model.pedido.gateways;

import com.ecommerce.webflux.model.pedido.Pedido;
import reactor.core.publisher.Flux;

public interface CocinaStreamGateway {
    void emitirActualizacionCocina(Pedido pedido);
    Flux<Pedido> suscribirseActualizaciones();
}
