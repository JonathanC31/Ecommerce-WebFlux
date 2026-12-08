package com.ecommerce.webflux.consumer.adapter;

import com.ecommerce.webflux.model.agente.DecisionAgente;
import com.ecommerce.webflux.model.agente.MensajeHistorial;
import com.ecommerce.webflux.model.agente.gateways.GeminiAgenteGateway;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.producto.Producto;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Component
public class GeminiRestAdapter implements GeminiAgenteGateway {

    private final WebClient webClient;
    private final JsonMapper jsonMapper;
    private final boolean agentEnabled;
    private final String apiKey;
    private final String model;
    private final String businessName;

    public GeminiRestAdapter(
            WebClient webClient,
            JsonMapper jsonMapper,
            @Value("${app.agent.enabled:false}") boolean agentEnabled,
            @Value("${app.agent.gemini.api-key:}") String apiKey,
            @Value("${app.agent.gemini.model:gemini-2.5-flash}") String model,
            @Value("${app.business.name:Restaurante}") String businessName
    ) {
        this.webClient = webClient;
        this.jsonMapper = jsonMapper;
        this.agentEnabled = agentEnabled;
        this.apiKey = apiKey;
        this.model = model;
        this.businessName = businessName;
    }

    @Override
    public boolean isEnabled() {
        return agentEnabled && apiKey != null && !apiKey.isBlank();
    }

    @Override
    public Mono<DecisionAgente> analizarMensajeDomicilio(
            String telefonoCliente,
            String nombrePerfil,
            String mensajeCliente,
            List<Producto> menuDisponible,
            List<Pedido> pedidosRecientesCliente,
            List<MensajeHistorial> historial
    ) {
        String systemPrompt = construirSystemPrompt(nombrePerfil, menuDisponible, pedidosRecientesCliente);

        List<Map<String, Object>> contents = new ArrayList<>();
        if (historial != null) {
            for (MensajeHistorial h : historial) {
                contents.add(Map.of(
                        "role", "model".equalsIgnoreCase(h.rol()) ? "model" : "user",
                        "parts", List.of(Map.of("text", h.contenido()))
                ));
            }
        }
        contents.add(Map.of(
                "role", "user",
                "parts", List.of(Map.of("text", mensajeCliente))
        ));

        Map<String, Object> payload = Map.of(
                "systemInstruction", Map.of("parts", List.of(Map.of("text", systemPrompt))),
                "contents", contents,
                "generationConfig", Map.of(
                        "temperature", 0.2,
                        "responseMimeType", "application/json"
                )
        );

        return webClient.post()
                .uri(uriBuilder -> uriBuilder
                        .path("/v1beta/models/" + model + ":generateContent")
                        .queryParam("key", apiKey)
                        .build())
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(payload)
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseGeminiResponse)
                .onErrorReturn(DecisionAgente.builder()
                        .confirmarPedido(false)
                        .respuestaCliente("Disculpa, en este momento tuve un inconveniente procesando tu mensaje. ¿Podrías repetirlo en unos segundos?")
                        .build());
    }

    private DecisionAgente parseGeminiResponse(String rawJson) {
        JsonNode root = jsonMapper.readTree(rawJson);
        JsonNode textNode = root.path("candidates").path(0)
                .path("content").path("parts").path(0).path("text");
        if (textNode.isMissingNode() || textNode.asText().isBlank()) {
            return DecisionAgente.builder()
                    .confirmarPedido(false)
                    .respuestaCliente("Hola, ¿en qué puedo ayudarte hoy con tu domicilio?")
                    .build();
        }
        return jsonMapper.readValue(textNode.asText(), DecisionAgente.class);
    }

    private String construirSystemPrompt(String nombrePerfil, List<Producto> menu, List<Pedido> recientes) {
        String catalogoTexto = menu.stream()
                .map(p -> String.format("- ID:%d | %s (%s) | Precio base: $%s COP",
                        p.id(), p.nombre(), p.categoria(), p.precioUnitario().toPlainString()))
                .collect(Collectors.joining("\n"));

        String pedidosTexto = recientes == null || recientes.isEmpty()
                ? "Sin pedidos previos registrados."
                : recientes.stream()
                        .map(p -> String.format("- Factura %s | Estado: %s | Total: $%s COP",
                                p.factura() != null ? p.factura().numeroFactura() : "#" + p.id(),
                                p.estado().name(),
                                p.total().toPlainString()))
                        .collect(Collectors.joining("\n"));

        return """
                Eres el agente oficial de domicilios por WhatsApp de %s.
                Atiendes de forma cálida, breve y clara en español colombiano.
                NO ofrecemos pagos con tarjeta en línea ni enlaces de pasarela.
                Métodos de pago permitidos: EFECTIVO (contraentrega), NEQUI, DAVIPLATA o TRANSFERENCIA.
                Si el cliente paga en EFECTIVO, pregúntale con qué billete o monto paga para llevarle el cambio exacto.
                Al subtotal de los platos el sistema suma automáticamente 19%% de IVA al generar la factura.

                Datos obligatorios antes de marcar "confirmarPedido": true:
                1. Platos y cantidades exactas del menú disponible (usando el ID numérico real del catálogo).
                2. Barrio de entrega (barrioEntrega) y ubicación exacta / señas de la casa (descripcionUbicacion).
                3. Método de pago (EFECTIVO, NEQUI, DAVIPLATA o TRANSFERENCIA).
                4. Confirmación explícita del cliente después de darle un resumen claro del pedido.

                Nombre de perfil WhatsApp del cliente: %s

                MENÚ DISPONIBLE HOY:
                %s

                PEDIDOS RECIENTES DE ESTE NÚMERO:
                %s

                Responde ESTRICTAMENTE con un objeto JSON con esta estructura exacta:
                {
                  "confirmarPedido": false,
                  "respuestaCliente": "Texto amable para enviar por WhatsApp",
                  "clienteNombre": "Nombre del cliente",
                  "direccionEntrega": "Dirección opcional",
                  "barrioEntrega": "Barrio",
                  "descripcionUbicacion": "Casa/señas exactas",
                  "indicacionesEntrega": "Notas opcionales",
                  "metodoPago": "EFECTIVO",
                  "montoRecibido": null,
                  "items": [
                    { "productoId": 1, "cantidad": 1, "especificaciones": "" }
                  ]
                }
                Solo pon "confirmarPedido": true en el turno exacto donde el cliente ya confirmó todos los datos para despachar a cocina.
                """.formatted(
                businessName,
                nombrePerfil != null ? nombrePerfil : "Cliente",
                catalogoTexto,
                pedidosTexto
        );
    }
}
