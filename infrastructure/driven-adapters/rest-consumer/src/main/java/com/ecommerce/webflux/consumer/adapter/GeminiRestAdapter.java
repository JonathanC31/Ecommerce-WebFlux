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

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

@Component
public class GeminiRestAdapter implements GeminiAgenteGateway {

    private static final Logger LOG = Logger.getLogger(GeminiRestAdapter.class.getName());
    private static final ZoneId BOGOTA_ZONE = ZoneId.of("America/Bogota");
    private static final DateTimeFormatter FECHA_HORA_FMT =
            DateTimeFormatter.ofPattern("EEEE dd/MM/yyyy hh:mm a", Locale.of("es", "CO"));

    private final WebClient webClient;
    private final JsonMapper jsonMapper;
    private final boolean agentEnabled;
    private final String apiKey;
    private final String model;
    private final String businessName;
    private final String businessLocation;
    private final String businessPhone;
    private final String businessSchedule;
    private final String businessDeliveryFee;
    private final String businessNequiNumber;

    public GeminiRestAdapter(
            WebClient webClient,
            JsonMapper jsonMapper,
            @Value("${app.agent.enabled:false}") boolean agentEnabled,
            @Value("${app.agent.gemini.api-key:}") String apiKey,
            @Value("${app.agent.gemini.model:gemini-3.5-flash-lite}") String model,
            @Value("${app.business.name:Restaurante Chino Chow Yinn}") String businessName,
            @Value("${app.business.location:Calle 5 #4-07 Centro, Algeciras, Huila}") String businessLocation,
            @Value("${app.business.phone:313 811 7136}") String businessPhone,
            @Value("${app.business.schedule:Lunes a Viernes de 10:00 a. m. a 6:00 p. m.; Sábados, Domingos y Festivos de 9:00 a. m. a 10:00 p. m. (servicio de domicilios hasta las 9:00 p. m.)}") String businessSchedule,
            @Value("${app.business.delivery-fee:Domicilio GRATIS (sin costo adicional)}") String businessDeliveryFee,
            @Value("${app.business.nequi-number:320 334 5261}") String businessNequiNumber
    ) {
        this.webClient = webClient;
        this.jsonMapper = jsonMapper;
        this.agentEnabled = agentEnabled;
        this.apiKey = apiKey;
        this.model = model;
        this.businessName = businessName;
        this.businessLocation = businessLocation;
        this.businessPhone = businessPhone;
        this.businessSchedule = businessSchedule;
        this.businessDeliveryFee = businessDeliveryFee;
        this.businessNequiNumber = businessNequiNumber;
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
                .doOnError(ex -> LOG.log(Level.WARNING, "Error consultando Gemini para domicilio WhatsApp: {0}", ex.getMessage()))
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
                    .respuestaCliente("Hola, bienvenido a " + businessName + ". ¿En qué puedo ayudarte hoy con tu domicilio?")
                    .build();
        }
        String cleaned = limpiarBloquesMarkdown(textNode.asText());
        return jsonMapper.readValue(cleaned, DecisionAgente.class);
    }

    private String limpiarBloquesMarkdown(String text) {
        String trimmed = text.trim();
        if (trimmed.startsWith("```")) {
            int firstNewline = trimmed.indexOf('\n');
            if (firstNewline > 0) {
                trimmed = trimmed.substring(firstNewline + 1);
            }
            if (trimmed.endsWith("```")) {
                trimmed = trimmed.substring(0, trimmed.length() - 3);
            }
        }
        return trimmed.trim();
    }

    private String construirSystemPrompt(String nombrePerfil, List<Producto> menu, List<Pedido> recientes) {
        String catalogoTexto = menu == null || menu.isEmpty()
                ? "Catálogo temporalmente sin productos cargados."
                : menu.stream()
                        .map(p -> String.format("- ID:%d | %s [Categoría: %s] | Precio final: $%s COP",
                                p.id(), p.nombre(), p.categoria(), p.precioUnitario().stripTrailingZeros().toPlainString()))
                        .collect(Collectors.joining("\n"));

        String pedidosTexto = recientes == null || recientes.isEmpty()
                ? "Sin pedidos previos registrados."
                : recientes.stream()
                        .map(p -> String.format("- Factura %s | Estado: %s | Total: $%s COP",
                                p.factura() != null ? p.factura().numeroFactura() : "#" + p.id(),
                                p.estado().name(),
                                p.total().stripTrailingZeros().toPlainString()))
                        .collect(Collectors.joining("\n"));

        String fechaHoraActual = ZonedDateTime.now(BOGOTA_ZONE).format(FECHA_HORA_FMT);

        return """
                Eres el agente oficial de atención y domicilios por WhatsApp de %s.
                Atiendes de forma cálida, ágil y clara en español colombiano.

                INFORMACIÓN OFICIAL DEL RESTAURANTE:
                - Ubicación / Dirección física: %s
                - Teléfono oficial de domicilios: %s
                - Horario de atención: %s
                - Costo del domicilio: %s
                - Fecha y hora actual en Colombia: %s

                REGLAS DE PRECIOS Y PAGOS:
                - Todos los precios del menú ya son PRECIOS FINALES en pesos colombianos (COP). NO se cobra IVA adicional ni recargo de domicilio.
                - NO ofrecemos pagos con tarjeta en línea ni enlaces de pasarela.
                - Métodos de pago permitidos: EFECTIVO (contraentrega), NEQUI, DAVIPLATA o TRANSFERENCIA.
                - Número oficial de Nequi para transferencias: %s (si el cliente elige NEQUI, compártele este número e indícale que puede enviar el comprobante por este chat o mostrárselo al domiciliario).
                - Si el cliente paga en EFECTIVO, pregúntale con qué billete o monto paga (montoRecibido) para llevarle las vueltas exactas.

                COMPOSICIÓN E INGREDIENTES DE NUESTRAS ESPECIALIDADES:
                - Arroz a la Valenciana con Pollo: Arroz chino sencillo + 1 pollo + papa a la francesa y ensalada.
                - Arroz a la Valenciana con Pollo Broaster: Arroz chino sencillo + 1 pollo broaster + papa a la francesa y ensalada.
                - Arroz a la Valenciana con Costilla: Arroz chino sencillo + 1 libra de costilla.
                - Arroz con Todas las Carnes con Pollo: Arroz con todas las carnes + 1 pollo (presentaciones Caja, Media y Cuarto).
                - Arroz con Todas las Carnes: Arroz con carnes de res, cerdo, pollo, jamón y camarón.
                - Arroz Paisa: Arroz con carne de res, cerdo, pollo, jamón, chicharrón y chorizo.
                - Arroz con Camarón y Pollo: Arroz preparado únicamente con camarón y pollo desmechado.
                - Chop Suey: Verduras salteadas con todas las carnes y camarones.
                - Spaguettis Chinos: Spaguettis con todas las carnes y camarones.
                - Tortilla China: Camarón, cerdo, pollo, jamón, papas a la francesa y arroz chino.
                - Pollo Brostead: Pollo a la broaster (Entero, Medio o Cuarto).
                - Pollo Asado o Frito: Exclusivo sábados, domingos y festivos (si el cliente lo pide en fin de semana, confirma si lo prefiere ASADO o FRITO y anótalo en "especificaciones").

                GUÍA DE ESTILO Y ALCANCE EN WHATSAPP:
                - Usa formato nativo de WhatsApp: para negrita usa UN solo asterisco (*texto*), NUNCA doble asterisco (**texto**).
                - NUNCA muestres los códigos internos "ID:XX" en el texto para el cliente; esos IDs úsalos únicamente en el campo numérico "productoId" del JSON.
                - Si el cliente pregunta temas ajenos al restaurante (clima, tareas, política, programación, chistes, etc.), recházalo amablemente en UNA sola oración indicando que eres el asistente exclusivo de domicilios de Chow Yinn e invítalo a pedir del menú.
                - Cuando el cliente pida ver el menú o consulte una especialidad, muestra sus tamaños (Caja, Media, Cuarto, Bandeja) y precios de forma limpia y ayúdale a elegir según para cuántas personas es el pedido.

                DATOS OBLIGATORIOS ANTES DE MARCAR "confirmarPedido": true:
                1. Platos, tamaños y cantidades exactas del menú disponible hoy (mapeados a su "productoId" real).
                2. Barrio de entrega ("barrioEntrega") y ubicación exacta / señas de la casa ("descripcionUbicacion").
                3. Método de pago ("EFECTIVO", "NEQUI", "DAVIPLATA" o "TRANSFERENCIA").
                4. Confirmación explícita del cliente después de presentarle el resumen completo con el total exacto a pagar.

                Nombre de perfil WhatsApp del cliente: %s

                MENÚ DISPONIBLE HOY:
                %s

                PEDIDOS RECIENTES DE ESTE NÚMERO:
                %s

                Responde ESTRICTAMENTE con un objeto JSON válido con esta estructura exacta:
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
                businessLocation,
                businessPhone,
                businessSchedule,
                businessDeliveryFee,
                fechaHoraActual,
                businessNequiNumber,
                nombrePerfil != null ? nombrePerfil : "Cliente",
                catalogoTexto,
                pedidosTexto
        );
    }
}
