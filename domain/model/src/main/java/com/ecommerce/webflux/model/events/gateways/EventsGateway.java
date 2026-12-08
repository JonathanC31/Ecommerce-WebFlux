package com.ecommerce.webflux.model.events.gateways;

import reactor.core.publisher.Mono;

public interface EventsGateway {
    String EVENT_PEDIDO_ACTUALIZADO = "ecommerce.pedido.actualizado";
    String EVENT_WHATSAPP_MENSAJE_ENTRANTE = "ecommerce.whatsapp.mensaje.entrante";

    Mono<Void> emit(Object event);
    Mono<Void> emit(String eventType, Object event);
    Mono<Void> notify(Object event);
}
