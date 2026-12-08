package com.ecommerce.webflux.consumer.adapter;

import com.ecommerce.webflux.model.agente.gateways.WhatsAppNotificacionGateway;
import lombok.extern.java.Log;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.logging.Level;

@Log
@Component
public class WhatsAppGraphRestAdapter implements WhatsAppNotificacionGateway {

    private final WebClient graphWebClient;
    private final boolean agentEnabled;
    private final String accessToken;
    private final String phoneNumberId;

    public WhatsAppGraphRestAdapter(
            WebClient.Builder webClientBuilder,
            @Value("${app.agent.enabled:false}") boolean agentEnabled,
            @Value("${app.agent.whatsapp.graph-url:https://graph.facebook.com/v22.0}") String graphBaseUrl,
            @Value("${app.agent.whatsapp.access-token:}") String accessToken,
            @Value("${app.agent.whatsapp.phone-number-id:}") String phoneNumberId
    ) {
        this.graphWebClient = webClientBuilder.baseUrl(graphBaseUrl).build();
        this.agentEnabled = agentEnabled;
        this.accessToken = accessToken;
        this.phoneNumberId = phoneNumberId;
    }

    @Override
    public boolean isEnabled() {
        return agentEnabled
                && accessToken != null && !accessToken.isBlank()
                && phoneNumberId != null && !phoneNumberId.isBlank();
    }

    @Override
    public Mono<Void> enviarMensajeTexto(String telefonoDestino, String mensaje) {
        if (!isEnabled()) {
            return Mono.empty();
        }

        Map<String, Object> body = Map.of(
                "messaging_product", "whatsapp",
                "recipient_type", "individual",
                "to", telefonoDestino,
                "type", "text",
                "text", Map.of("preview_url", false, "body", mensaje)
        );

        return graphWebClient.post()
                .uri("/{phoneNumberId}/messages", phoneNumberId)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(String.class)
                .doOnError(err -> log.log(Level.WARNING, "Error enviando respuesta a WhatsApp Graph API: {0}", err.getMessage()))
                .then();
    }
}
