package com.ecommerce.webflux.usecase.agente;

import com.ecommerce.webflux.model.agente.DecisionAgente;
import com.ecommerce.webflux.model.agente.gateways.GeminiAgenteGateway;
import com.ecommerce.webflux.model.agente.gateways.SesionConversacionGateway;
import com.ecommerce.webflux.model.agente.gateways.WhatsAppNotificacionGateway;
import com.ecommerce.webflux.model.events.PedidoEstadoEvento;
import com.ecommerce.webflux.model.events.WhatsAppMensajeEvento;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.OrigenCanal;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.usecase.catalogo.ProductoUseCase;
import com.ecommerce.webflux.usecase.pedido.PedidoUseCase;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.util.List;

@RequiredArgsConstructor
public class AgenteDomicilioUseCase {

    private final ProductoUseCase productoUseCase;
    private final PedidoUseCase pedidoUseCase;
    private final PedidoRepository pedidoRepository;
    private final SesionConversacionGateway sesionConversacionGateway;
    private final GeminiAgenteGateway geminiAgenteGateway;
    private final WhatsAppNotificacionGateway whatsAppNotificacionGateway;

    public Mono<Void> procesarMensajeWhatsApp(WhatsAppMensajeEvento evento) {
        if (!geminiAgenteGateway.isEnabled() || !whatsAppNotificacionGateway.isEnabled()) {
            return Mono.empty();
        }
        if (evento == null || evento.fromPhone() == null || evento.textBody() == null || evento.textBody().isBlank()) {
            return Mono.empty();
        }

        boolean esFinDeSemana = esFinDeSemanaHoy();

        return Mono.zip(
                        productoUseCase.findAllDisponibles()
                                .filter(p -> esFinDeSemana || !esSoloFinDeSemana(p))
                                .collectList(),
                        pedidoRepository.findLatestByTelefono(evento.fromPhone(), 2).collectList(),
                        sesionConversacionGateway.obtenerHistorial(evento.fromPhone()).defaultIfEmpty(List.of())
                )
                .flatMap(tuple -> EnrutadorRespuestasRapidas.intentarResolverSinIa(
                                evento.textBody(),
                                evento.profileName(),
                                tuple.getT1(),
                                tuple.getT2(),
                                tuple.getT3()
                        )
                        .map(Mono::just)
                        .orElseGet(() -> geminiAgenteGateway.analizarMensajeDomicilio(
                                        evento.fromPhone(),
                                        evento.profileName(),
                                        evento.textBody(),
                                        tuple.getT1(),
                                        tuple.getT2(),
                                        tuple.getT3()
                                )
                                .flatMap(decision -> ejecutarDecision(evento, decision))))
                .flatMap(respuestaFinal -> sesionConversacionGateway
                        .guardarInteraccion(evento.fromPhone(), evento.textBody(), respuestaFinal)
                        .onErrorResume(err -> Mono.empty())
                        .then(whatsAppNotificacionGateway.enviarMensajeTexto(evento.fromPhone(), respuestaFinal)));
    }

    public Mono<Void> notificarCambioEstadoSiAplica(PedidoEstadoEvento evento) {
        if (!whatsAppNotificacionGateway.isEnabled() || evento == null) {
            return Mono.empty();
        }
        if (!OrigenCanal.WHATSAPP.name().equalsIgnoreCase(evento.origenCanal())
                || evento.clienteTelefono() == null || evento.clienteTelefono().isBlank()) {
            return Mono.empty();
        }

        if (EstadoPedido.EN_CAMINO.name().equalsIgnoreCase(evento.estado())) {
            String msg = "¡Hola " + evento.clienteNombre() + "! Tu pedido " + evento.numeroFactura()
                    + " ya salió de cocina y va EN CAMINO a tu domicilio.";
            return whatsAppNotificacionGateway.enviarMensajeTexto(evento.clienteTelefono(), msg);
        }
        return Mono.empty();
    }

    private Mono<String> ejecutarDecision(WhatsAppMensajeEvento evento, DecisionAgente decision) {
        if (!decision.confirmarPedido() || decision.items() == null || decision.items().isEmpty()) {
            return Mono.just(decision.respuestaCliente());
        }

        MetodoPago metodoPago = parseMetodoPago(decision.metodoPago());
        List<PedidoUseCase.ItemSolicitud> items = decision.items().stream()
                .map(i -> new PedidoUseCase.ItemSolicitud(i.productoId(), i.cantidad(), i.especificaciones()))
                .toList();

        PedidoUseCase.CrearPedidoCommand cmd = new PedidoUseCase.CrearPedidoCommand(
                decision.clienteNombre() != null && !decision.clienteNombre().isBlank()
                        ? decision.clienteNombre() : evento.profileName(),
                null,
                evento.fromPhone(),
                decision.direccionEntrega(),
                decision.barrioEntrega(),
                decision.descripcionUbicacion(),
                decision.indicacionesEntrega(),
                metodoPago,
                decision.montoRecibido(),
                OrigenCanal.WHATSAPP,
                items
        );

        return pedidoUseCase.crearPedido(cmd)
                .map(pedido -> formatearConfirmacionPedido(decision.respuestaCliente(), pedido))
                .onErrorResume(err -> Mono.just(
                        "No pude registrar el pedido todavía: " + err.getMessage()
                                + ". ¿Me confirmas los datos para intentarlo de nuevo?"));
    }

    private String formatearConfirmacionPedido(String mensajeBase, Pedido pedido) {
        StringBuilder sb = new StringBuilder();
        if (mensajeBase != null && !mensajeBase.isBlank()) {
            sb.append(mensajeBase.trim()).append("\n\n");
        }
        sb.append("Pedido confirmado: ").append(pedido.factura().numeroFactura()).append("\n");
        sb.append("Total: $").append(pedido.total().toPlainString()).append(" COP\n");
        sb.append("Pago: ").append(pedido.metodoPago().name());
        if (pedido.cambioEntregar() != null && pedido.cambioEntregar().signum() > 0) {
            sb.append(" (Cambio a entregar: $").append(pedido.cambioEntregar().toPlainString()).append(" COP)");
        }
        sb.append("\nEstado: En preparación en cocina.");
        return sb.toString();
    }

    private MetodoPago parseMetodoPago(String raw) {
        if (raw == null) {
            return MetodoPago.EFECTIVO;
        }
        try {
            return MetodoPago.valueOf(raw.trim().toUpperCase());
        } catch (IllegalArgumentException ex) {
            return MetodoPago.EFECTIVO;
        }
    }

    private boolean esFinDeSemanaHoy() {
        DayOfWeek hoy = LocalDate.now().getDayOfWeek();
        return hoy == DayOfWeek.SATURDAY || hoy == DayOfWeek.SUNDAY;
    }

    private boolean esSoloFinDeSemana(Producto p) {
        return p.nombre() != null && p.nombre().toLowerCase().contains("fines de semana");
    }
}
