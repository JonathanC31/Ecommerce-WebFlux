package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.model.events.WhatsAppMensajeEvento;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

@Component
public class WhatsAppWebhookHandler {

    private final EventsGateway eventsGateway;
    private final JsonMapper jsonMapper;
    private final String verifyToken;
    private final String appSecret;

    public WhatsAppWebhookHandler(
            EventsGateway eventsGateway,
            JsonMapper jsonMapper,
            @Value("${app.agent.whatsapp.verify-token:}") String verifyToken,
            @Value("${app.agent.whatsapp.app-secret:}") String appSecret
    ) {
        this.eventsGateway = eventsGateway;
        this.jsonMapper = jsonMapper;
        this.verifyToken = verifyToken;
        this.appSecret = appSecret;
    }

    public Mono<ServerResponse> verificarWebhook(ServerRequest request) {
        String mode = request.queryParam("hub.mode").orElse("");
        String token = request.queryParam("hub.verify_token").orElse("");
        String challenge = request.queryParam("hub.challenge").orElse("");

        if ("subscribe".equals(mode) && verifyToken != null && !verifyToken.isBlank() && verifyToken.equals(token)) {
            return ServerResponse.ok()
                    .contentType(MediaType.TEXT_PLAIN)
                    .bodyValue(challenge);
        }
        return ServerResponse.status(HttpStatus.FORBIDDEN).build();
    }

    public Mono<ServerResponse> recibirEventoWebhook(ServerRequest request) {
        String signatureHeader = request.headers().firstHeader("X-Hub-Signature-256");

        return request.bodyToMono(String.class)
                .defaultIfEmpty("")
                .flatMap(rawBody -> {
                    if (!esFirmaValida(rawBody, signatureHeader)) {
                        return Mono.error(DomainException.unauthorized("Firma X-Hub-Signature-256 inválida"));
                    }
                    List<WhatsAppMensajeEvento> mensajes = extraerMensajesTexto(rawBody);
                    return Flux.fromIterable(mensajes)
                            .flatMap(evento -> eventsGateway.emit(EventsGateway.EVENT_WHATSAPP_MENSAJE_ENTRANTE, evento))
                            .then(ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue("{\"status\":\"EVENT_RECEIVED\"}"));
                });
    }

    private boolean esFirmaValida(String rawBody, String signatureHeader) {
        if (appSecret == null || appSecret.isBlank()) {
            return true;
        }
        if (signatureHeader == null || !signatureHeader.startsWith("sha256=")) {
            return false;
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(appSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] computed = mac.doFinal(rawBody.getBytes(StandardCharsets.UTF_8));
            String expected = "sha256=" + HexFormat.of().formatHex(computed);
            return MessageDigest.isEqual(
                    expected.getBytes(StandardCharsets.UTF_8),
                    signatureHeader.getBytes(StandardCharsets.UTF_8)
            );
        } catch (Exception ex) {
            return false;
        }
    }

    private List<WhatsAppMensajeEvento> extraerMensajesTexto(String rawBody) {
        List<WhatsAppMensajeEvento> eventos = new ArrayList<>();
        if (rawBody == null || rawBody.isBlank()) {
            return eventos;
        }
        JsonNode root = jsonMapper.readTree(rawBody);
        for (JsonNode entry : root.path("entry")) {
            for (JsonNode change : entry.path("changes")) {
                JsonNode value = change.path("value");
                String profileName = value.path("contacts").path(0).path("profile").path("name").asText("Cliente");
                for (JsonNode msg : value.path("messages")) {
                    if ("text".equals(msg.path("type").asText())) {
                        String id = msg.path("id").asText();
                        String from = msg.path("from").asText();
                        String body = msg.path("text").path("body").asText();
                        if (!from.isBlank() && !body.isBlank()) {
                            eventos.add(new WhatsAppMensajeEvento(id, from, profileName, body, LocalDateTime.now()));
                        }
                    }
                }
            }
        }
        return eventos;
    }
}
