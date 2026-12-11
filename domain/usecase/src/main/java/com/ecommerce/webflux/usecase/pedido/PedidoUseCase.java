package com.ecommerce.webflux.usecase.pedido;

import com.ecommerce.webflux.model.caja.MovimientoCaja;
import com.ecommerce.webflux.model.caja.TurnoCaja;
import com.ecommerce.webflux.model.caja.gateways.TurnoCajaRepository;
import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.events.OperacionEvento;
import com.ecommerce.webflux.model.events.PedidoEstadoEvento;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.*;
import com.ecommerce.webflux.model.pedido.gateways.CocinaStreamGateway;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.pedido.gateways.ReferenciaClienteGateway;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import com.ecommerce.webflux.model.salon.SolicitudAnulacion;
import com.ecommerce.webflux.model.salon.gateways.MesaSalonRepository;
import com.ecommerce.webflux.model.salon.gateways.SolicitudAnulacionRepository;
import com.ecommerce.webflux.usecase.caja.CajaUseCase;
import com.ecommerce.webflux.usecase.salon.SalonUseCase;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.*;

@RequiredArgsConstructor
public class PedidoUseCase {

    private static final BigDecimal IVA_RATE = BigDecimal.ZERO;
    private static final Set<EstadoPedido> ESTADOS_EN_COCINA = Set.of(
            EstadoPedido.CONFIRMADO,
            EstadoPedido.PREPARANDO
    );

    private final PedidoRepository pedidoRepository;
    private final ProductoRepository productoRepository;
    private final EventsGateway eventsGateway;
    private final CocinaStreamGateway cocinaStreamGateway;
    private final OperacionStreamGateway operacionStreamGateway;
    private final ReferenciaClienteGateway referenciaClienteGateway;
    private final TurnoCajaRepository turnoCajaRepository;
    private final MesaSalonRepository mesaSalonRepository;
    private final SolicitudAnulacionRepository solicitudAnulacionRepository;
    private final SalonUseCase salonUseCase;
    private final CajaUseCase cajaUseCase;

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

    public record CrearPedidoOperativoCommand(
            TipoServicio tipoServicio,
            Integer numeroMesa,
            String referenciaCliente,
            String clienteNombre,
            String clienteTelefono,
            String clienteDireccion,
            String barrioEntrega,
            String descripcionUbicacion,
            String indicacionesEntrega,
            MetodoPago metodoPago,
            BigDecimal montoRecibido,
            Long actorId,
            String actorNombre,
            OrigenCanal origenCanal,
            List<ItemSolicitud> items
    ) {
    }

    public record PagoSolicitud(
            MetodoPago metodoPago,
            BigDecimal montoRecibido
    ) {
    }

    public record ConfirmacionEntregaDomicilio(
            boolean cobradoEfectivo,
            boolean transferenciaPendiente,
            BigDecimal montoRecibidoEfectivo
    ) {
    }

    /**
     * Entrada pública de Domicilios (Tienda Web y Bot WhatsApp).
     * Nace con factura PENDIENTE_PAGO hasta confirmar entrega en efectivo o transferencia en Caja.
     */
    public Mono<Pedido> crearPedido(CrearPedidoCommand cmd) {
        if (cmd == null) {
            return Mono.error(DomainException.badRequest("Datos del pedido requeridos"));
        }
        CrearPedidoOperativoCommand opCmd = new CrearPedidoOperativoCommand(
                TipoServicio.DOMICILIO,
                null,
                null,
                cmd.clienteNombre(),
                cmd.clienteTelefono(),
                cmd.clienteDireccion(),
                cmd.barrioEntrega(),
                cmd.descripcionUbicacion(),
                cmd.indicacionesEntrega(),
                cmd.metodoPago(),
                cmd.montoRecibido(),
                null,
                null,
                cmd.origenCanal() != null ? cmd.origenCanal() : OrigenCanal.WEB,
                cmd.items()
        );
        return crearPedidoInterno(opCmd, cmd.clienteEmail());
    }

    public Mono<Pedido> crearPedidoOperativo(CrearPedidoOperativoCommand cmd) {
        return crearPedidoInterno(cmd, null);
    }

    private Mono<Pedido> crearPedidoInterno(CrearPedidoOperativoCommand cmd, String clienteEmail) {
        if (cmd == null || cmd.items() == null || cmd.items().isEmpty()) {
            return Mono.error(DomainException.badRequest("El pedido debe tener al menos un producto"));
        }
        TipoServicio tipo = cmd.tipoServicio() != null ? cmd.tipoServicio() : TipoServicio.DOMICILIO;

        Mono<Void> validacionMesa = validarMesaParaCreacion(tipo, cmd.numeroMesa());

        return validacionMesa
                .then(construirDetallesDesdeCatalogo(cmd.items(), 1, cmd.actorId(), cmd.actorNombre()))
                .flatMap(detalles -> {
                    BigDecimal subtotal = sumarSubtotales(detalles);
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

                    LocalDateTime ahora = AppTime.now();
                    String nombreCliente = resolverNombreClientePorTipo(tipo, cmd.numeroMesa(), cmd.clienteNombre());
                    OrigenCanal canal = cmd.origenCanal() != null
                            ? cmd.origenCanal()
                            : (tipo == TipoServicio.MESA ? OrigenCanal.SALON : OrigenCanal.CAJA);

                    Pedido nuevoPedido = Pedido.builder()
                            .fecha(ahora)
                            .tipoServicio(tipo)
                            .numeroMesa(cmd.numeroMesa())
                            .meseroId(tipo == TipoServicio.MESA ? cmd.actorId() : null)
                            .meseroNombre(tipo == TipoServicio.MESA ? cmd.actorNombre() : null)
                            .rondaActual(1)
                            .vueltasEntregadas(false)
                            .clienteNombre(nombreCliente)
                            .clienteEmail(clienteEmail)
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
                            .origenCanal(canal)
                            .factura(Factura.builder()
                                    .fechaEmision(ahora)
                                    .subtotal(subtotal)
                                    .iva(iva)
                                    .total(total)
                                    .estado(EstadoFactura.PENDIENTE_PAGO.name())
                                    .build())
                            .detalles(detalles)
                            .build();

                    return pedidoRepository.crearPedidoConFactura(nuevoPedido);
                })
                .flatMap(creado -> guardarReferenciaSiExiste(creado, cmd.referenciaCliente()))
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> agregarRondaItems(Long pedidoId, List<ItemSolicitud> nuevosItems,
                                          Long actorId, String actorNombre) {
        if (nuevosItems == null || nuevosItems.isEmpty()) {
            return Mono.error(DomainException.badRequest("Debes seleccionar al menos un producto para agregar"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.estado() == EstadoPedido.CANCELADO || actual.estaCerrado()) {
                        return Mono.error(DomainException.conflict("El pedido ya está cerrado y no admite adiciones"));
                    }
                    if (actual.estaPagado()) {
                        return Mono.error(DomainException.conflict(
                                "La factura ya fue pagada. Crea un pedido nuevo para los productos adicionales."));
                    }

                    int nuevaRonda = actual.rondaActualEfectiva() + 1;
                    return construirDetallesDesdeCatalogo(nuevosItems, nuevaRonda, actorId, actorNombre)
                            .flatMap(detallesNuevos -> {
                                List<DetallePedido> todos = new ArrayList<>(
                                        actual.detalles() != null ? actual.detalles() : List.of());
                                todos.addAll(detallesNuevos);

                                BigDecimal nuevoSubtotal = sumarSubtotales(todos);
                                BigDecimal nuevoIva = nuevoSubtotal.multiply(IVA_RATE).setScale(2, RoundingMode.HALF_UP);
                                BigDecimal nuevoTotal = nuevoSubtotal.add(nuevoIva).setScale(2, RoundingMode.HALF_UP);

                                BigDecimal nuevoCambio = BigDecimal.ZERO;
                                if (actual.montoRecibido() != null && actual.montoRecibido().compareTo(nuevoTotal) >= 0) {
                                    nuevoCambio = actual.montoRecibido().subtract(nuevoTotal).setScale(2, RoundingMode.HALF_UP);
                                }

                                Factura facturaActualizada = actual.factura() != null
                                        ? actual.factura().toBuilder()
                                                .subtotal(nuevoSubtotal)
                                                .iva(nuevoIva)
                                                .total(nuevoTotal)
                                                .build()
                                        : null;

                                Pedido actualizado = actual.toBuilder()
                                        .rondaActual(nuevaRonda)
                                        .subtotal(nuevoSubtotal)
                                        .iva(nuevoIva)
                                        .total(nuevoTotal)
                                        .cambioEntregar(nuevoCambio)
                                        // Regresa a cocina con la nueva ronda y bloquea Mesa Atendida hasta entregarla
                                        .estado(EstadoPedido.PREPARANDO)
                                        .mesaAtendidaAt(null)
                                        .factura(facturaActualizada)
                                        .detalles(todos)
                                        .build();

                                return pedidoRepository.agregarDetallesYActualizarPedido(actualizado, detallesNuevos);
                            });
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> eliminarDetallePedido(Long pedidoId, Long detalleId) {
        if (detalleId == null) {
            return Mono.error(DomainException.badRequest("Identificador de ítem requerido"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.estado() == EstadoPedido.CANCELADO || actual.estaCerrado()) {
                        return Mono.error(DomainException.conflict("No se puede modificar un pedido cerrado o cancelado"));
                    }
                    if (actual.estaPagado()) {
                        return Mono.error(DomainException.conflict("No se pueden quitar productos de una factura ya pagada"));
                    }
                    List<DetallePedido> restantes = (actual.detalles() == null ? List.<DetallePedido>of() : actual.detalles())
                            .stream()
                            .filter(d -> !detalleId.equals(d.id()))
                            .toList();

                    if (restantes.size() == (actual.detalles() == null ? 0 : actual.detalles().size())) {
                        return Mono.error(DomainException.notFound("El producto indicado no pertenece a este pedido"));
                    }
                    if (restantes.isEmpty()) {
                        return Mono.error(DomainException.badRequest(
                                "Un pedido no puede quedar sin productos. Usa 'Descartar pedido' para anularlo."));
                    }

                    BigDecimal subtotal = sumarSubtotales(restantes);
                    BigDecimal iva = subtotal.multiply(IVA_RATE).setScale(2, RoundingMode.HALF_UP);
                    BigDecimal total = subtotal.add(iva).setScale(2, RoundingMode.HALF_UP);

                    BigDecimal cambio = BigDecimal.ZERO;
                    if (actual.montoRecibido() != null && actual.montoRecibido().compareTo(total) >= 0) {
                        cambio = actual.montoRecibido().subtract(total).setScale(2, RoundingMode.HALF_UP);
                    }

                    Factura fac = actual.factura() != null
                            ? actual.factura().toBuilder().subtotal(subtotal).iva(iva).total(total).build()
                            : null;

                    Pedido actualizado = actual.toBuilder()
                            .subtotal(subtotal)
                            .iva(iva)
                            .total(total)
                            .cambioEntregar(cambio)
                            .factura(fac)
                            .detalles(restantes)
                            .build();

                    return pedidoRepository.eliminarDetalleYActualizarPedido(actualizado, detalleId);
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> marcarEntregadoEnMesa(Long pedidoId, Long actorId, String actorNombre) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.MESA) {
                        return Mono.error(DomainException.badRequest("Esta acción es exclusiva para pedidos de Mesa"));
                    }
                    if (actual.estado() != EstadoPedido.PREPARANDO && actual.estado() != EstadoPedido.CONFIRMADO) {
                        return Mono.error(DomainException.conflict("El pedido no se encuentra pendiente de salida de cocina"));
                    }
                    Pedido actualizado = actual.toBuilder()
                            .estado(EstadoPedido.ENTREGADO_EN_MESA)
                            .entregadoAt(AppTime.now())
                            .entregadoPorId(actorId)
                            .entregadoPorNombre(actorNombre)
                            .build();
                    return pedidoRepository.guardarCambiosPedidoYFactura(actualizado);
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> marcarMesaAtendida(Long pedidoId) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.MESA) {
                        return Mono.error(DomainException.badRequest("Esta acción es exclusiva para pedidos de Mesa"));
                    }
                    if (actual.estado() != EstadoPedido.ENTREGADO_EN_MESA) {
                        return Mono.error(DomainException.conflict(
                                "Primero debes confirmar 'Pedido entregado (en la mesa)' antes de marcar 'Mesa atendida'"));
                    }
                    Pedido actualizado = actual.toBuilder()
                            .estado(EstadoPedido.MESA_ATENDIDA)
                            .mesaAtendidaAt(AppTime.now())
                            .build();
                    return pedidoRepository.guardarCambiosPedidoYFactura(actualizado);
                })
                .flatMap(this::limpiarReferenciaSiCerrado)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> pasarParaLlevarAEspera(Long pedidoId) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.PARA_LLEVAR) {
                        return Mono.error(DomainException.badRequest("La zona de espera es exclusiva para pedidos Para llevar"));
                    }
                    if (actual.estado() != EstadoPedido.PREPARANDO && actual.estado() != EstadoPedido.CONFIRMADO) {
                        return Mono.error(DomainException.conflict("El pedido ya salió de cocina"));
                    }
                    Pedido actualizado = actual.toBuilder()
                            .estado(EstadoPedido.LISTO_DESPACHO)
                            .enEsperaAt(AppTime.now())
                            .build();
                    return pedidoRepository.guardarCambiosPedidoYFactura(actualizado);
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> entregarParaLlevar(Long pedidoId, PagoSolicitud pagoOpcional, String actorNombre) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.PARA_LLEVAR) {
                        return Mono.error(DomainException.badRequest("Esta acción es exclusiva para pedidos Para llevar"));
                    }
                    if (actual.estado() == EstadoPedido.CANCELADO) {
                        return Mono.error(DomainException.conflict("No se puede entregar un pedido cancelado"));
                    }

                    Mono<Pedido> baseMono;
                    if (!actual.estaPagado() && pagoOpcional != null && pagoOpcional.metodoPago() != null) {
                        baseMono = aplicarPagoEnPedido(actual, pagoOpcional, actorNombre);
                    } else {
                        baseMono = Mono.just(actual);
                    }

                    return baseMono.flatMap(conPago -> {
                        LocalDateTime ahora = AppTime.now();
                        Pedido entregado = conPago.toBuilder()
                                .estado(EstadoPedido.ENTREGADO)
                                .enEsperaAt(conPago.enEsperaAt() != null ? conPago.enEsperaAt() : ahora)
                                .entregadoAt(ahora)
                                .entregadoPorNombre(actorNombre)
                                .build();
                        return pedidoRepository.guardarCambiosPedidoYFactura(entregado);
                    });
                })
                .flatMap(this::limpiarReferenciaSiCerrado)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> actualizarPagaCon(Long pedidoId, BigDecimal montoRecibido) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.estaPagado() || actual.estado() == EstadoPedido.CANCELADO) {
                        return Mono.error(DomainException.conflict("El pedido ya fue pagado o cancelado"));
                    }
                    BigDecimal recibido = null;
                    BigDecimal cambio = BigDecimal.ZERO;
                    if (montoRecibido != null && montoRecibido.compareTo(BigDecimal.ZERO) > 0) {
                        if (montoRecibido.compareTo(actual.total()) < 0) {
                            return Mono.error(DomainException.badRequest(
                                    "El monto con el que paga el cliente no puede ser menor al total del pedido"));
                        }
                        recibido = montoRecibido.setScale(2, RoundingMode.HALF_UP);
                        cambio = recibido.subtract(actual.total()).setScale(2, RoundingMode.HALF_UP);
                    }
                    Pedido actualizado = actual.toBuilder()
                            .metodoPago(MetodoPago.EFECTIVO)
                            .montoRecibido(recibido)
                            .cambioEntregar(cambio)
                            .build();
                    return pedidoRepository.guardarCambiosPedidoYFactura(actualizado);
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> despacharDomicilioEnCamino(Long pedidoId, Long actorId, String actorNombre) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.DOMICILIO) {
                        return Mono.error(DomainException.badRequest("Esta acción es exclusiva para Domicilios"));
                    }
                    if (actual.estado() == EstadoPedido.CANCELADO || actual.estado() == EstadoPedido.ENTREGADO) {
                        return Mono.error(DomainException.conflict("El domicilio ya fue entregado o cancelado"));
                    }

                    boolean llevaVueltas = !actual.estaPagado()
                            && actual.metodoPago() == MetodoPago.EFECTIVO
                            && actual.cambioEntregar() != null
                            && actual.cambioEntregar().compareTo(BigDecimal.ZERO) > 0;

                    Pedido enCamino = actual.toBuilder()
                            .estado(EstadoPedido.EN_CAMINO)
                            .enCaminoAt(AppTime.now())
                            .vueltasEntregadas(llevaVueltas)
                            .build();

                    Mono<Void> movVueltas = llevaVueltas
                            ? registrarMovimientoTurnoSiAbierto(
                                    enCamino.id(),
                                    "VUELTAS_SALIDA",
                                    enCamino.cambioEntregar(),
                                    "Salida de vueltas domicilio Orden #" + enCamino.id())
                            : Mono.empty();

                    return pedidoRepository.guardarCambiosPedidoYFactura(enCamino)
                            .flatMap(saved -> movVueltas.thenReturn(saved));
                })
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> entregarDomicilio(Long pedidoId, ConfirmacionEntregaDomicilio cmd,
                                          Long actorId, String actorNombre) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() != TipoServicio.DOMICILIO) {
                        return Mono.error(DomainException.badRequest("Esta acción es exclusiva para Domicilios"));
                    }
                    if (actual.estado() == EstadoPedido.CANCELADO) {
                        return Mono.error(DomainException.conflict("El domicilio se encuentra cancelado"));
                    }

                    boolean teniaVueltas = actual.vueltasEntregadas();
                    LocalDateTime ahora = AppTime.now();

                    // Caso 1: Ya estaba pagado (transferencia verificada en Caja previamente)
                    if (actual.estaPagado()) {
                        Pedido entregado = actual.toBuilder()
                                .estado(EstadoPedido.ENTREGADO)
                                .entregadoAt(ahora)
                                .entregadoPorId(actorId)
                                .entregadoPorNombre(actorNombre)
                                .vueltasEntregadas(false)
                                .build();
                        return pedidoRepository.guardarCambiosPedidoYFactura(entregado);
                    }

                    // Caso 2: Transferencia pendiente de confirmar en Caja (sale de domiciliario, queda en Caja)
                    if (cmd != null && cmd.transferenciaPendiente() && !cmd.cobradoEfectivo()) {
                        Pedido entregadoPendientePago = actual.toBuilder()
                                .estado(EstadoPedido.ENTREGADO)
                                .entregadoAt(ahora)
                                .entregadoPorId(actorId)
                                .entregadoPorNombre(actorNombre)
                                .vueltasEntregadas(false)
                                .build();

                        Mono<Void> retornoVueltas = teniaVueltas
                                ? registrarMovimientoTurnoSiAbierto(
                                        actual.id(),
                                        "VUELTAS_RETORNO",
                                        actual.cambioEntregar(),
                                        "Retorno de vueltas no usadas Orden #" + actual.id())
                                : Mono.empty();

                        return pedidoRepository.guardarCambiosPedidoYFactura(entregadoPendientePago)
                                .flatMap(saved -> retornoVueltas.thenReturn(saved));
                    }

                    // Caso 3: Cobrado en efectivo al entregar -> queda ENTREGADO y PAGADA
                    BigDecimal recibido = (cmd != null && cmd.montoRecibidoEfectivo() != null
                            && cmd.montoRecibidoEfectivo().compareTo(BigDecimal.ZERO) > 0)
                            ? cmd.montoRecibidoEfectivo()
                            : (actual.montoRecibido() != null ? actual.montoRecibido() : actual.total());

                    PagoSolicitud pagoEfectivo = new PagoSolicitud(MetodoPago.EFECTIVO, recibido);
                    return aplicarPagoEnPedido(actual, pagoEfectivo, actorNombre != null ? actorNombre : "Domiciliario")
                            .flatMap(conPago -> {
                                Pedido finalizado = conPago.toBuilder()
                                        .estado(EstadoPedido.ENTREGADO)
                                        .entregadoAt(ahora)
                                        .entregadoPorId(actorId)
                                        .entregadoPorNombre(actorNombre)
                                        .vueltasEntregadas(false)
                                        .build();

                                Mono<Void> retornoVueltas = teniaVueltas
                                        ? registrarMovimientoTurnoSiAbierto(
                                                actual.id(),
                                                "VUELTAS_RETORNO",
                                                actual.cambioEntregar(),
                                                "Liquidación efectivo y vueltas domicilio Orden #" + actual.id())
                                        : Mono.empty();

                                return pedidoRepository.guardarCambiosPedidoYFactura(finalizado)
                                        .flatMap(saved -> retornoVueltas.thenReturn(saved));
                            });
                })
                .flatMap(this::limpiarReferenciaSiCerrado)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> registrarPagoPedido(Long pedidoId, PagoSolicitud pago, String confirmadoPor) {
        if (pago == null || pago.metodoPago() == null) {
            return Mono.error(DomainException.badRequest("Debes indicar el método de pago"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.estado() == EstadoPedido.CANCELADO) {
                        return Mono.error(DomainException.conflict("No se puede cobrar un pedido cancelado"));
                    }
                    if (actual.estaPagado()) {
                        return Mono.error(DomainException.conflict("Este pedido ya se encuentra marcado como pagado"));
                    }
                    return aplicarPagoEnPedido(actual, pago, confirmadoPor)
                            .flatMap(pedidoRepository::guardarCambiosPedidoYFactura);
                })
                .flatMap(this::limpiarReferenciaSiCerrado)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> cancelarPedido(Long pedidoId, String motivo, String actorNombre) {
        if (motivo == null || motivo.isBlank()) {
            return Mono.error(DomainException.badRequest("Debes indicar el motivo de la anulación"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.estado() == EstadoPedido.CANCELADO) {
                        return Mono.just(actual);
                    }
                    boolean estabaPagado = actual.estaPagado();
                    boolean teniaVueltas = actual.vueltasEntregadas();

                    Factura facAnulada = actual.factura() != null
                            ? actual.factura().toBuilder()
                                    .estado(EstadoFactura.ANULADA.name())
                                    .confirmadoPor(actorNombre)
                                    .build()
                            : null;

                    Pedido cancelado = actual.toBuilder()
                            .estado(EstadoPedido.CANCELADO)
                            .motivoCancelacion(motivo.trim())
                            .vueltasEntregadas(false)
                            .factura(facAnulada)
                            .build();

                    Mono<Void> movs = Mono.empty();
                    if (teniaVueltas) {
                        movs = movs.then(registrarMovimientoTurnoSiAbierto(
                                actual.id(),
                                "VUELTAS_RETORNO",
                                actual.cambioEntregar(),
                                "Devolución de vueltas por cancelación Orden #" + actual.id()
                        ));
                    }
                    if (estabaPagado) {
                        movs = movs.then(registrarMovimientoTurnoSiAbierto(
                                actual.id(),
                                "REVERSO_ANULACION",
                                actual.total(),
                                "Reverso por anulación (" + motivo.trim() + ") Orden #" + actual.id()
                        ));
                    }

                    final Mono<Void> movsFinal = movs;
                    return pedidoRepository.guardarCambiosPedidoYFactura(cancelado)
                            .flatMap(saved -> movsFinal
                                    .then(referenciaClienteGateway.eliminarReferencia(saved.id()))
                                    .thenReturn(saved));
                })
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<SolicitudAnulacion> solicitarAnulacionMesero(Long pedidoId, Long meseroId,
                                                             String meseroNombre, String motivo) {
        if (motivo == null || motivo.isBlank()) {
            return Mono.error(DomainException.badRequest("Indica el motivo por el cual solicitas anular el pedido"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(pedido -> {
                    if (pedido.estado() == EstadoPedido.CANCELADO || pedido.estaCerrado()) {
                        return Mono.error(DomainException.conflict("El pedido ya está cerrado o cancelado"));
                    }
                    SolicitudAnulacion nueva = SolicitudAnulacion.builder()
                            .pedidoId(pedido.id())
                            .numeroMesa(pedido.numeroMesa())
                            .meseroId(meseroId)
                            .meseroNombre(meseroNombre != null ? meseroNombre : "Mesero")
                            .motivo(motivo.trim())
                            .estado("PENDIENTE")
                            .fechaSolicitud(AppTime.now())
                            .build();
                    return solicitudAnulacionRepository.save(nueva);
                })
                .doOnNext(saved -> operacionStreamGateway.emitir(
                        OperacionStreamGateway.EVENTO_ANULACION,
                        String.valueOf(saved.id()),
                        saved
                ));
    }

    public Flux<SolicitudAnulacion> listarSolicitudesAnulacionPendientes() {
        return solicitudAnulacionRepository.findPendientes();
    }

    public Mono<SolicitudAnulacion> resolverSolicitudAnulacion(Long solicitudId, boolean aprobar, String resueltoPor) {
        return solicitudAnulacionRepository.findById(solicitudId)
                .switchIfEmpty(Mono.error(DomainException.notFound("Solicitud de anulación no encontrada")))
                .flatMap(actual -> {
                    if (!"PENDIENTE".equalsIgnoreCase(actual.estado())) {
                        return Mono.error(DomainException.conflict("Esta solicitud ya fue resuelta"));
                    }
                    SolicitudAnulacion resuelta = actual.toBuilder()
                            .estado(aprobar ? "APROBADA" : "RECHAZADA")
                            .resueltoPor(resueltoPor)
                            .fechaResolucion(AppTime.now())
                            .build();

                    Mono<Void> accionPedido = aprobar
                            ? cancelarPedido(
                                    actual.pedidoId(),
                                    "Solicitado por " + actual.meseroNombre() + ": " + actual.motivo(),
                                    resueltoPor
                            ).then()
                            : Mono.empty();

                    return accionPedido.then(solicitudAnulacionRepository.save(resuelta));
                })
                .doOnNext(saved -> operacionStreamGateway.emitir(
                        OperacionStreamGateway.EVENTO_ANULACION,
                        String.valueOf(saved.id()),
                        saved
                ));
    }

    /* ── Consultas Operativas con Referencia Efímera desde Redis ── */

    public Flux<Pedido> listarPedidosCocina() {
        return adjuntarReferenciasEnLote(pedidoRepository.findByEstadosOrderByFechaAsc(ESTADOS_EN_COCINA));
    }

    public Flux<Pedido> listarPedidosSalonActivos(Long meseroIdFiltro) {
        return adjuntarReferenciasEnLote(
                pedidoRepository.findOperativosActivos()
                        .filter(p -> !p.estaCerrado())
                        .filter(p -> p.tipoServicioEfectivo() == TipoServicio.MESA)
                        .filter(p -> meseroIdFiltro == null || meseroIdFiltro.equals(p.meseroId()))
        );
    }

    public Flux<Pedido> listarDomiciliosActivos() {
        return adjuntarReferenciasEnLote(
                pedidoRepository.findOperativosPorTipo(TipoServicio.DOMICILIO)
                        .filter(p -> p.estado() != EstadoPedido.ENTREGADO && p.estado() != EstadoPedido.CANCELADO)
        );
    }

    public Flux<Pedido> listarPedidosOperativosCaja() {
        return adjuntarReferenciasEnLote(
                pedidoRepository.findOperativosActivos()
                        .filter(p -> !p.estaCerrado())
        );
    }

    public Mono<Pedido> obtenerFacturaPorPedido(Long pedidoId, String requesterEmail, boolean isStaff) {
        if (requesterEmail == null || requesterEmail.isBlank()) {
            return Mono.error(DomainException.forbidden("Debe iniciar sesión para consultar esta factura"));
        }
        return obtenerPedidoExistente(pedidoId)
                .flatMap(pedido -> {
                    if (!isStaff && (pedido.clienteEmail() == null
                            || !pedido.clienteEmail().equalsIgnoreCase(requesterEmail))) {
                        return Mono.error(DomainException.forbidden("No tiene permisos para ver esta factura"));
                    }
                    return adjuntarReferenciaCliente(pedido);
                });
    }

    public Flux<Pedido> streamPedidosCocina() {
        return cocinaStreamGateway.suscribirseActualizaciones();
    }

    public Flux<OperacionEvento> streamOperacion() {
        return operacionStreamGateway.suscribirse();
    }

    /* Compatibilidad con endpoints previos de cocina */
    public Mono<Pedido> actualizarEstadoCocina(Long pedidoId, EstadoPedido nuevoEstado) {
        if (nuevoEstado == null) {
            return Mono.error(DomainException.badRequest("El nuevo estado es obligatorio"));
        }
        if (nuevoEstado == EstadoPedido.EN_CAMINO) {
            return despacharDomicilioEnCamino(pedidoId, null, "Operación");
        }
        if (nuevoEstado == EstadoPedido.ENTREGADO) {
            return marcarPedidoEntregado(pedidoId);
        }
        return pedidoRepository.actualizarEstado(pedidoId, nuevoEstado)
                .switchIfEmpty(Mono.error(DomainException.notFound("Pedido no encontrado: " + pedidoId)))
                .flatMap(this::adjuntarReferenciaCliente)
                .flatMap(this::publicarActualizacionIntegral);
    }

    public Mono<Pedido> marcarPedidoEntregado(Long pedidoId) {
        return obtenerPedidoExistente(pedidoId)
                .flatMap(actual -> {
                    if (actual.tipoServicioEfectivo() == TipoServicio.DOMICILIO) {
                        return entregarDomicilio(
                                pedidoId,
                                new ConfirmacionEntregaDomicilio(actual.metodoPago() == MetodoPago.EFECTIVO, false, null),
                                null,
                                "Operación"
                        );
                    }
                    if (actual.tipoServicioEfectivo() == TipoServicio.PARA_LLEVAR) {
                        return entregarParaLlevar(pedidoId, null, "Caja");
                    }
                    return marcarEntregadoEnMesa(pedidoId, null, "Salón");
                });
    }

    /* ── Helpers privados ── */

    private Mono<Pedido> obtenerPedidoExistente(Long pedidoId) {
        if (pedidoId == null) {
            return Mono.error(DomainException.badRequest("Identificador de pedido requerido"));
        }
        return pedidoRepository.findByIdConDetalles(pedidoId)
                .switchIfEmpty(Mono.error(DomainException.notFound("Pedido no encontrado: " + pedidoId)));
    }

    private Mono<Void> validarMesaParaCreacion(TipoServicio tipo, Integer numeroMesa) {
        if (tipo == TipoServicio.MESA) {
            if (numeroMesa == null || numeroMesa <= 0) {
                return Mono.error(DomainException.badRequest("Debes seleccionar un número de mesa válido"));
            }
            return mesaSalonRepository.findByNumero(numeroMesa)
                    .switchIfEmpty(Mono.error(DomainException.badRequest("La mesa #" + numeroMesa + " no existe")))
                    .flatMap(mesa -> {
                        if (!mesa.activa()) {
                            return Mono.error(DomainException.badRequest("La mesa #" + numeroMesa + " está inhabilitada"));
                        }
                        return pedidoRepository.findActivoEnMesa(numeroMesa)
                                .filter(existente -> existente.tipoServicioEfectivo() == TipoServicio.MESA && !existente.estaCerrado())
                                .flatMap(existente -> Mono.<Void>error(DomainException.conflict(
                                        "La Mesa #" + numeroMesa + " ya tiene una cuenta abierta (Orden #"
                                                + existente.id() + "). Agrega productos a esa cuenta.")));
                    });
        }
        if (tipo == TipoServicio.PARA_LLEVAR && numeroMesa != null && numeroMesa > 0) {
            return mesaSalonRepository.findByNumero(numeroMesa)
                    .switchIfEmpty(Mono.error(DomainException.badRequest("La mesa de espera #" + numeroMesa + " no existe")))
                    .then();
        }
        return Mono.empty();
    }

    private Mono<List<DetallePedido>> construirDetallesDesdeCatalogo(List<ItemSolicitud> items,
                                                                     int ronda,
                                                                     Long actorId,
                                                                     String actorNombre) {
        return Flux.fromIterable(items)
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
                                        .ronda(ronda)
                                        .agregadoPorId(actorId)
                                        .agregadoPorNombre(actorNombre)
                                        .build());
                            });
                })
                .collectList();
    }

    private Mono<Pedido> aplicarPagoEnPedido(Pedido actual, PagoSolicitud pago, String confirmadoPor) {
        MetodoPago metodo = pago.metodoPago();
        BigDecimal recibido = null;
        BigDecimal cambio = BigDecimal.ZERO;

        if (metodo == MetodoPago.EFECTIVO) {
            BigDecimal montoIn = (pago.montoRecibido() != null && pago.montoRecibido().compareTo(BigDecimal.ZERO) > 0)
                    ? pago.montoRecibido()
                    : actual.total();
            if (montoIn.compareTo(actual.total()) < 0) {
                return Mono.error(DomainException.badRequest(
                        "El monto recibido en efectivo es menor al total a cobrar"));
            }
            recibido = montoIn.setScale(2, RoundingMode.HALF_UP);
            cambio = recibido.subtract(actual.total()).setScale(2, RoundingMode.HALF_UP);
        }

        final BigDecimal recibidoFinal = recibido;
        final BigDecimal cambioFinal = cambio;
        LocalDateTime ahora = AppTime.now();

        return turnoCajaRepository.findTurnoAbierto()
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .map(turnoOpt -> {
                    Long turnoId = turnoOpt.map(TurnoCaja::id).orElse(null);
                    Factura facPagada = (actual.factura() != null ? actual.factura().toBuilder() : Factura.builder()
                            .pedidoId(actual.id())
                            .fechaEmision(ahora)
                            .subtotal(actual.subtotal())
                            .iva(actual.iva())
                            .total(actual.total()))
                            .estado(EstadoFactura.PAGADA.name())
                            .metodoPagoReal(metodo.name())
                            .montoRecibido(recibidoFinal)
                            .cambio(cambioFinal)
                            .confirmadoPor(confirmadoPor)
                            .build();

                    return actual.toBuilder()
                            .metodoPago(metodo)
                            .montoRecibido(recibidoFinal)
                            .cambioEntregar(cambioFinal)
                            .pagadoAt(ahora)
                            .turnoCajaId(turnoId)
                            .factura(facPagada)
                            .build();
                });
    }

    private Mono<Void> registrarMovimientoTurnoSiAbierto(Long pedidoId, String tipo,
                                                         BigDecimal monto, String descripcion) {
        if (monto == null || monto.compareTo(BigDecimal.ZERO) <= 0) {
            return Mono.empty();
        }
        return turnoCajaRepository.findTurnoAbierto()
                .flatMap(turno -> turnoCajaRepository.registrarMovimiento(MovimientoCaja.builder()
                        .turnoCajaId(turno.id())
                        .pedidoId(pedidoId)
                        .tipo(tipo)
                        .monto(monto.setScale(2, RoundingMode.HALF_UP))
                        .descripcion(descripcion)
                        .fecha(AppTime.now())
                        .build()))
                .then();
    }

    private Mono<Pedido> guardarReferenciaSiExiste(Pedido pedido, String referencia) {
        if (referencia == null || referencia.isBlank() || pedido.id() == null) {
            return Mono.just(pedido);
        }
        String limpia = referencia.trim();
        return referenciaClienteGateway.guardarReferencia(pedido.id(), limpia)
                .thenReturn(pedido.toBuilder().referenciaCliente(limpia).build());
    }

    private Mono<Pedido> adjuntarReferenciaCliente(Pedido pedido) {
        if (pedido == null || pedido.id() == null || pedido.referenciaCliente() != null) {
            return Mono.justOrEmpty(pedido);
        }
        return referenciaClienteGateway.obtenerReferencia(pedido.id())
                .map(ref -> pedido.toBuilder().referenciaCliente(ref).build())
                .defaultIfEmpty(pedido);
    }

    private Flux<Pedido> adjuntarReferenciasEnLote(Flux<Pedido> fuente) {
        return fuente.collectList()
                .flatMapMany(lista -> {
                    if (lista.isEmpty()) {
                        return Flux.empty();
                    }
                    List<Long> ids = lista.stream().map(Pedido::id).filter(Objects::nonNull).toList();
                    return referenciaClienteGateway.obtenerReferencias(ids)
                            .defaultIfEmpty(Map.of())
                            .flatMapMany(mapa -> Flux.fromIterable(lista)
                                    .map(p -> mapa.containsKey(p.id())
                                            ? p.toBuilder().referenciaCliente(mapa.get(p.id())).build()
                                            : p));
                });
    }

    private Mono<Pedido> limpiarReferenciaSiCerrado(Pedido pedido) {
        if (pedido.estaCerrado() && pedido.id() != null) {
            return referenciaClienteGateway.eliminarReferencia(pedido.id())
                    .thenReturn(pedido.toBuilder().referenciaCliente(null).build());
        }
        return adjuntarReferenciaCliente(pedido);
    }

    private Mono<Pedido> publicarActualizacionIntegral(Pedido pedido) {
        // 1. Stream legado de Cocina + nuevo Bus unificado de Operación
        cocinaStreamGateway.emitirActualizacionCocina(pedido);
        operacionStreamGateway.emitir(
                OperacionStreamGateway.EVENTO_PEDIDO,
                String.valueOf(pedido.id()),
                pedido
        );

        // 2. Si el pedido tiene mesa asociada, emitir actualización en vivo para Meseros, Caja y Salón 3D
        Mono<Void> mesaSse = pedido.numeroMesa() != null
                ? salonUseCase.emitirEstadoActualizadoDeMesa(pedido.numeroMesa()).then()
                : Mono.empty();

        // 3. Emitir estado vivo de Caja
        Mono<Void> cajaSse = cajaUseCase.notificarActualizacionCajaEnVivo()
                .onErrorResume(err -> Mono.empty());

        // 4. Notificación WhatsApp exclusivamente para pedidos DOMICILIO con teléfono
        Mono<Void> whatsappEvent = Mono.empty();
        if (pedido.tipoServicioEfectivo() == TipoServicio.DOMICILIO
                && pedido.clienteTelefono() != null && !pedido.clienteTelefono().isBlank()) {
            PedidoEstadoEvento evento = new PedidoEstadoEvento(
                    pedido.id(),
                    pedido.factura() != null ? pedido.factura().numeroFactura() : null,
                    pedido.clienteNombre(),
                    pedido.clienteTelefono(),
                    pedido.estado().name(),
                    pedido.origenCanal() != null ? pedido.origenCanal().name() : OrigenCanal.WEB.name(),
                    pedido.total(),
                    AppTime.now()
            );
            whatsappEvent = eventsGateway.emit(EventsGateway.EVENT_PEDIDO_ACTUALIZADO, evento)
                    .onErrorResume(err -> Mono.empty());
        }

        return Mono.when(mesaSse, cajaSse, whatsappEvent).thenReturn(pedido);
    }

    private BigDecimal sumarSubtotales(List<DetallePedido> detalles) {
        return detalles.stream()
                .map(DetallePedido::subtotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add)
                .setScale(2, RoundingMode.HALF_UP);
    }

    private String resolverNombreClientePorTipo(TipoServicio tipo, Integer numeroMesa, String nombre) {
        if (nombre != null && !nombre.isBlank()) {
            return nombre.trim();
        }
        if (tipo == TipoServicio.MESA && numeroMesa != null) {
            return "Mesa " + numeroMesa;
        }
        if (tipo == TipoServicio.PARA_LLEVAR) {
            return "Para llevar";
        }
        return "Consumidor final";
    }
}
