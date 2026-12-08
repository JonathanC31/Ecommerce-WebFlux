package com.ecommerce.webflux.events.handlers;

import com.ecommerce.webflux.model.events.PedidoEstadoEvento;
import com.ecommerce.webflux.model.events.WhatsAppMensajeEvento;
import com.ecommerce.webflux.usecase.agente.AgenteDomicilioUseCase;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import lombok.RequiredArgsConstructor;
import lombok.extern.java.Log;
import org.reactivecommons.async.impl.config.annotations.EnableEventListeners;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

import java.util.logging.Level;

@Log
@RequiredArgsConstructor
@EnableEventListeners
public class EventsHandler {

    private final AgenteDomicilioUseCase agenteDomicilioUseCase;
    private final JsonMapper jsonMapper;

    public Mono<Void> handleWhatsAppMensaje(CloudEvent event) {
        CloudEventData data = event.getData();
        if (data == null) {
            return Mono.empty();
        }
        return Mono.fromCallable(() -> jsonMapper.readValue(data.toBytes(), WhatsAppMensajeEvento.class))
                .flatMap(agenteDomicilioUseCase::procesarMensajeWhatsApp)
                .doOnError(err -> log.log(Level.WARNING, "Error procesando evento WhatsApp: {0}", err.getMessage()))
                .onErrorResume(err -> Mono.empty());
    }

    public Mono<Void> handlePedidoActualizado(CloudEvent event) {
        CloudEventData data = event.getData();
        if (data == null) {
            return Mono.empty();
        }
        return Mono.fromCallable(() -> jsonMapper.readValue(data.toBytes(), PedidoEstadoEvento.class))
                .flatMap(agenteDomicilioUseCase::notificarCambioEstadoSiAplica)
                .doOnError(err -> log.log(Level.WARNING, "Error procesando notificación de estado de pedido: {0}", err.getMessage()))
                .onErrorResume(err -> Mono.empty());
    }
}
