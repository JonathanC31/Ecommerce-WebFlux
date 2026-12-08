package com.ecommerce.webflux.usecase.pedido;

import com.ecommerce.webflux.model.events.PedidoEstadoEvento;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.*;
import com.ecommerce.webflux.model.pedido.gateways.CocinaStreamGateway;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

@RequiredArgsConstructor
public class PedidoUseCase {

    private static final BigDecimal IVA_RATE = new BigDecimal("0.19");
    private static final Set<EstadoPedido> ESTADOS_ACTIVOS_COCINA = Set.of(
            EstadoPedido.CONFIRMADO,
            EstadoPedido.PREPARANDO,
            EstadoPedido.LISTO_DESPACHO,
            EstadoPedido.EN_CAMINO
    );

    private final PedidoRepository pedidoRepository;
    private final ProductoRepository productoRepository;
    private final EventsGateway eventsGateway;
    private final CocinaStreamGateway cocinaStreamGateway;

    public record ItemSolicitud(Long productoId, int cantidad, String especificaciones) {
    }

    public record CrearPedidoCommand(
            String clienteNombre,
            String clienteEmail,
            String clienteTelefono,
            String clienteDireccion,
            String barrioEntrega,
            String descripcionUbicacion,
            String indicacionesEntrega,
            MetodoPago metodoPago,
            BigDecimal montoRecibido,
            OrigenCanal origenCanal,
            List<ItemSolicitud> items
    ) {
    }

    public Mono<Pedido> crearPedido(CrearPedidoCommand cmd) {
        if (cmd == null || cmd.items() == null || cmd.items().isEmpty()) {
            return Mono.error(DomainException.badRequest("El pedido debe tener al menos un producto"));
        }

        return Flux.fromIterable(cmd.items())
                .concatMap(item -> {
                    if (item.cantidad() <= 0) {
                        return Mono.error(DomainException.badRequest("La cantidad debe ser mayor a cero"));
                    }
                    return productoRepository.findById(item.productoId())
                            .switchIfEmpty(Mono.error(DomainException.notFound("Producto no encontrado: " + item.productoId())))
                            .flatMap(producto -> {
                                if (!producto.estaDisponible()) {
                                    return Mono.error(DomainException.badRequest(
                                            "El plato '" + producto.nombre() + "' está agotado temporalmente"));
                                }
                                BigDecimal subtotalItem = producto.precioUnitario()
                                        .multiply(BigDecimal.valueOf(item.cantidad()))
                                        .setScale(2, RoundingMode.HALF_UP);

                                return Mono.just(DetallePedido.builder()
                                        .productoId(producto.id())
                                        .nombreProducto(producto.nombre())
                                        .precioUnitario(producto.precioUnitario())
                                        .cantidad(item.cantidad())
                                        .subtotal(subtotalItem)
                                        .especificaciones(item.especificaciones())
                                        .build());
                            });
                })
                .collectList()
                .flatMap(detalles -> {
                    BigDecimal subtotal = detalles.stream()
                            .map(DetallePedido::subtotal)
                            .reduce(BigDecimal.ZERO, BigDecimal::add)
                            .setScale(2, RoundingMode.HALF_UP);

                    BigDecimal iva = subtotal.multiply(IVA_RATE).setScale(2, RoundingMode.HALF_UP);
                    BigDecimal total = subtotal.add(iva).setScale(2, RoundingMode.HALF_UP);

                    MetodoPago metodo = cmd.metodoPago() != null ? cmd.metodoPago() : MetodoPago.EFECTIVO;
                    BigDecimal montoRecibido = null;
                    BigDecimal cambioEntregar = BigDecimal.ZERO;

                    if (metodo == MetodoPago.EFECTIVO && cmd.montoRecibido() != null
                            && cmd.montoRecibido().compareTo(BigDecimal.ZERO) > 0) {
                        if (cmd.montoRecibido().compareTo(total) < 0) {
                            return Mono.error(DomainException.badRequest(
                                    "El monto recibido en efectivo es menor al total del pedido"));
                        }
                        montoRecibido = cmd.montoRecibido().setScale(2, RoundingMode.HALF_UP);
                        cambioEntregar = montoRecibido.subtract(total).setScale(2, RoundingMode.HALF_UP);
                    }

                    LocalDateTime ahora = LocalDateTime.now();
                    Pedido nuevoPedido = Pedido.builder()
                            .fecha(ahora)
                            .clienteNombre(normalizarCliente(cmd.clienteNombre()))
                            .clienteEmail(cmd.clienteEmail())
                            .clienteTelefono(cmd.clienteTelefono())
                            .clienteDireccion(cmd.clienteDireccion())
                            .datosEntrega(DatosEntrega.builder()
                                    .barrioEntrega(cmd.barrioEntrega())
                                    .descripcionUbicacion(cmd.descripcionUbicacion())
                                    .indicacionesEntrega(cmd.indicacionesEntrega())
                                    .build())
                            .subtotal(subtotal)
                            .iva(iva)
                            .total(total)
                            .metodoPago(metodo)
                            .montoRecibido(montoRecibido)
                            .cambioEntregar(cambioEntregar)
                            .estado(EstadoPedido.PREPARANDO)
                            .origenCanal(cmd.origenCanal() != null ? cmd.origenCanal() : OrigenCanal.WEB)
                            .factura(Factura.builder()
                                    .fechaEmision(ahora)
                                    .subtotal(subtotal)
                                    .iva(iva)
                                    .total(total)
                                    .estado("PAGADA")
                                    .build())
                            .detalles(detalles)
                            .build();

                    return pedidoRepository.crearPedidoConFactura(nuevoPedido);
                })
                .flatMap(this::publicarActualizacionPedido);
    }

    public Mono<Pedido> obtenerFacturaPorPedido(Long pedidoId, String requesterEmail, boolean isAdmin) {
        if (requesterEmail == null || requesterEmail.isBlank()) {
            return Mono.error(DomainException.forbidden("Debe iniciar sesión para consultar esta factura"));
        }
        return pedidoRepository.findByIdConDetalles(pedidoId)
                .switchIfEmpty(Mono.error(DomainException.notFound("Pedido no encontrado: " + pedidoId)))
                .flatMap(pedido -> {
                    if (!isAdmin && (pedido.clienteEmail() == null
                            || !pedido.clienteEmail().equalsIgnoreCase(requesterEmail))) {
                        return Mono.error(DomainException.forbidden("No tiene permisos para ver esta factura"));
                    }
                    return Mono.just(pedido);
                });
    }

    public Flux<Pedido> listarPedidosCocina() {
        return pedidoRepository.findByEstadosOrderByFechaAsc(ESTADOS_ACTIVOS_COCINA);
    }

    public Flux<Pedido> streamPedidosCocina() {
        return cocinaStreamGateway.suscribirseActualizaciones();
    }

    public Mono<Pedido> actualizarEstadoCocina(Long pedidoId, EstadoPedido nuevoEstado) {
        if (nuevoEstado == null) {
            return Mono.error(DomainException.badRequest("El nuevo estado es obligatorio"));
        }
        return pedidoRepository.actualizarEstado(pedidoId, nuevoEstado)
                .switchIfEmpty(Mono.error(DomainException.notFound("Pedido no encontrado: " + pedidoId)))
                .flatMap(this::publicarActualizacionPedido);
    }

    public Mono<Pedido> marcarPedidoEntregado(Long pedidoId) {
        return actualizarEstadoCocina(pedidoId, EstadoPedido.ENTREGADO);
    }

    private Mono<Pedido> publicarActualizacionPedido(Pedido pedido) {
        // Emitimos de inmediato al stream SSE local para latencia sub-milisegundo en Cocina
        cocinaStreamGateway.emitirActualizacionCocina(pedido);

        PedidoEstadoEvento evento = new PedidoEstadoEvento(
                pedido.id(),
                pedido.factura() != null ? pedido.factura().numeroFactura() : null,
                pedido.clienteNombre(),
                pedido.clienteTelefono(),
                pedido.estado().name(),
                pedido.origenCanal() != null ? pedido.origenCanal().name() : OrigenCanal.WEB.name(),
                pedido.total(),
                LocalDateTime.now()
        );

        return eventsGateway.emit(EventsGateway.EVENT_PEDIDO_ACTUALIZADO, evento)
                .onErrorResume(err -> Mono.empty())
                .thenReturn(pedido);
    }

    private String normalizarCliente(String nombre) {
        return (nombre == null || nombre.isBlank()) ? "Consumidor final" : nombre.trim();
    }
}
