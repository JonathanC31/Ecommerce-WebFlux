package com.ecommerce.webflux.events.handlers;

import com.ecommerce.webflux.model.events.WhatsAppMensajeEvento;
import com.ecommerce.webflux.usecase.agente.AgenteDomicilioUseCase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventsHandlerTest {

    @Mock
    private AgenteDomicilioUseCase agenteDomicilioUseCase;

    private EventsHandler eventsHandler;
    private JsonMapper jsonMapper;

    @BeforeEach
    void setUp() {
        jsonMapper = JsonMapper.builder().build();
        eventsHandler = new EventsHandler(agenteDomicilioUseCase, jsonMapper);
    }

    @Test
    void handleWhatsAppMensajeTest() {
        when(agenteDomicilioUseCase.procesarMensajeWhatsApp(any())).thenReturn(Mono.empty());

        WhatsAppMensajeEvento payload = new WhatsAppMensajeEvento(
                "wamid.1", "573130000000", "Cliente", "Hola", LocalDateTime.now()
        );
        CloudEvent event = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:ecommerce:webflux"))
                .withType("ecommerce.whatsapp.mensaje.entrante")
                .withData("application/json", jsonMapper.writeValueAsBytes(payload))
                .build();

        StepVerifier.create(eventsHandler.handleWhatsAppMensaje(event))
                .verifyComplete();
    }
}
