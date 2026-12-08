package com.ecommerce.webflux.model.agente.gateways;

import reactor.core.publisher.Mono;

public interface WhatsAppNotificacionGateway {
    boolean isEnabled();
    Mono<Void> enviarMensajeTexto(String telefonoDestino, String mensaje);
}
