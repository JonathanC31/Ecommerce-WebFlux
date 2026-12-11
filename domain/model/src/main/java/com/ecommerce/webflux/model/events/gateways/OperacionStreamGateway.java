package com.ecommerce.webflux.model.events.gateways;

import com.ecommerce.webflux.model.events.OperacionEvento;
import reactor.core.publisher.Flux;

public interface OperacionStreamGateway {
    String EVENTO_PEDIDO = "pedido-actualizado";
    String EVENTO_MESA = "mesa-actualizada";
    String EVENTO_CAJA = "caja-actualizada";
    String EVENTO_ANULACION = "solicitud-anulacion";

    void emitir(String tipo, String id, Object data);
    Flux<OperacionEvento> suscribirse();
}
