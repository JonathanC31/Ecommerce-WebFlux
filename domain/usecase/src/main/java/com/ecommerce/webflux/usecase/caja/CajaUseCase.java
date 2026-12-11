package com.ecommerce.webflux.usecase.caja;

import com.ecommerce.webflux.model.caja.EstadoCajaVivo;
import com.ecommerce.webflux.model.caja.TurnoCaja;
import com.ecommerce.webflux.model.caja.gateways.TurnoCajaRepository;
import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.contabilidad.CategoriaEgreso;
import com.ecommerce.webflux.model.contabilidad.Egreso;
import com.ecommerce.webflux.model.contabilidad.gateways.EgresoRepository;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.usuario.gateways.TokenVersionCacheGateway;
import com.ecommerce.webflux.model.usuario.gateways.UsuarioRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

@RequiredArgsConstructor
public class CajaUseCase {

    private final TurnoCajaRepository turnoCajaRepository;
    private final PedidoRepository pedidoRepository;
    private final EgresoRepository egresoRepository;
    private final UsuarioRepository usuarioRepository;
    private final TokenVersionCacheGateway tokenVersionCacheGateway;
    private final OperacionStreamGateway operacionStreamGateway;

    public Mono<EstadoCajaVivo> obtenerEstadoCajaVivo() {
        Mono<List<Pedido>> sinTurnoMono = pedidoRepository.findPagadosSinTurno().collectList();
        Mono<List<Pedido>> operativosMono = pedidoRepository.findOperativosActivos().collectList();
        Mono<List<Egreso>> egresosMono = egresoRepository.findAllOrderByFechaDesc().collectList();

        return turnoCajaRepository.findTurnoAbierto()
                .flatMap(turno -> Mono.zip(sinTurnoMono, operativosMono, egresosMono,
                                calcularPedidosPagadosDeTurno(turno.id()))
                        .map(tuple -> construirEstadoConTurno(
                                turno,
                                tuple.getT1(),
                                tuple.getT2(),
                                tuple.getT3(),
                                tuple.getT4()
                        )))
                .switchIfEmpty(Mono.defer(() -> Mono.zip(sinTurnoMono, operativosMono)
                        .map(tuple -> construirEstadoSinTurno(tuple.getT1(), tuple.getT2()))));
    }

    public Mono<EstadoCajaVivo> abrirCaja(Long usuarioId, String usuarioNombre,
                                          BigDecimal baseInicial, String observaciones) {
        BigDecimal base = baseInicial != null ? baseInicial.setScale(2, RoundingMode.HALF_UP) : BigDecimal.ZERO;
        if (base.compareTo(BigDecimal.ZERO) < 0) {
            return Mono.error(DomainException.badRequest("La base inicial no puede ser negativa"));
        }

        return turnoCajaRepository.findTurnoAbierto()
                .flatMap(existente -> Mono.<EstadoCajaVivo>error(
                        DomainException.conflict("Ya existe un turno de caja abierto (#" + existente.id() + ")")))
                .switchIfEmpty(Mono.defer(() -> {
                    TurnoCaja nuevo = TurnoCaja.builder()
                            .usuarioAperturaId(usuarioId)
                            .usuarioAperturaNombre(usuarioNombre != null ? usuarioNombre : "Caja")
                            .fechaApertura(AppTime.now())
                            .estado("ABIERTA")
                            .baseInicial(base)
                            .totalVentasEfectivo(BigDecimal.ZERO)
                            .totalVentasDomicilioEfectivo(BigDecimal.ZERO)
                            .totalVentasDigital(BigDecimal.ZERO)
                            .totalEgresosEfectivo(BigDecimal.ZERO)
                            .totalReversosEfectivo(BigDecimal.ZERO)
                            .efectivoEsperado(base)
                            .cantidadPedidos(0)
                            .observaciones(observaciones)
                            .build();

                    return turnoCajaRepository.save(nuevo)
                            .flatMap(saved -> pedidoRepository.asignarPagosSinTurnoATurno(saved.id())
                                    .then(obtenerEstadoCajaVivo()))
                            .doOnNext(this::emitirEventoCaja);
                }));
    }

    public Mono<Egreso> registrarGastoCaja(String descripcion, BigDecimal monto,
                                           String categoria, boolean pagadoConCaja) {
        if (descripcion == null || descripcion.isBlank()) {
            return Mono.error(DomainException.badRequest("El concepto del gasto es obligatorio"));
        }
        if (monto == null || monto.compareTo(BigDecimal.ZERO) <= 0) {
            return Mono.error(DomainException.badRequest("El monto del gasto debe ser mayor a cero"));
        }

        String catNorm = (categoria == null || categoria.isBlank())
                ? CategoriaEgreso.COMPRA_INSUMOS.name()
                : categoria.trim().toUpperCase().replace(" ", "_");

        return turnoCajaRepository.findTurnoAbierto()
                .map(TurnoCaja::id)
                .defaultIfEmpty(-1L)
                .flatMap(turnoId -> {
                    if (pagadoConCaja && turnoId <= 0) {
                        return Mono.error(DomainException.conflict(
                                "Para registrar un gasto pagado con efectivo del cajón, primero debes abrir la caja"));
                    }
                    Egreso nuevo = Egreso.builder()
                            .descripcion(descripcion.trim())
                            .monto(monto.setScale(2, RoundingMode.HALF_UP))
                            .fecha(AppTime.now())
                            .categoria(catNorm)
                            .turnoCajaId(turnoId > 0 ? turnoId : null)
                            .pagadoConCaja(pagadoConCaja)
                            .tipo("GASTO")
                            .build();
                    return egresoRepository.save(nuevo);
                })
                .flatMap(saved -> obtenerEstadoCajaVivo()
                        .doOnNext(this::emitirEventoCaja)
                        .thenReturn(saved));
    }

    public Mono<TurnoCaja> cerrarCaja(Long usuarioId, String usuarioNombre,
                                      BigDecimal efectivoContado, String observaciones) {
        return turnoCajaRepository.findTurnoAbierto()
                .switchIfEmpty(Mono.error(DomainException.conflict("No hay ningún turno de caja abierto en este momento")))
                .flatMap(abierto -> obtenerEstadoCajaVivo()
                        .flatMap(vivo -> {
                            BigDecimal esperado = vivo.efectivoEsperadoCajon();
                            BigDecimal contado = efectivoContado != null
                                    ? efectivoContado.setScale(2, RoundingMode.HALF_UP)
                                    : esperado;
                            BigDecimal diferencia = contado.subtract(esperado).setScale(2, RoundingMode.HALF_UP);

                            TurnoCaja cerrado = abierto.toBuilder()
                                    .usuarioCierreId(usuarioId)
                                    .usuarioCierreNombre(usuarioNombre != null ? usuarioNombre : "Caja")
                                    .fechaCierre(AppTime.now())
                                    .estado("CERRADA")
                                    .totalVentasEfectivo(vivo.ventasEfectivoLocal())
                                    .totalVentasDomicilioEfectivo(vivo.ventasEfectivoDomicilios())
                                    .totalVentasDigital(vivo.ventasDigitales())
                                    .totalEgresosEfectivo(vivo.gastosEfectivoCaja())
                                    .totalReversosEfectivo(vivo.reversosEfectivo())
                                    .efectivoEsperado(esperado)
                                    .efectivoContado(contado)
                                    .diferencia(diferencia)
                                    .cantidadPedidos(vivo.cantidadPedidosPagados())
                                    .observaciones(observaciones != null ? observaciones : abierto.observaciones())
                                    .build();

                            return turnoCajaRepository.save(cerrado);
                        }))
                .flatMap(cerrado -> revocarSesionesDeMeseros()
                        .then(obtenerEstadoCajaVivo().doOnNext(this::emitirEventoCaja))
                        .thenReturn(cerrado));
    }

    public Flux<TurnoCaja> listarHistorialTurnos() {
        return turnoCajaRepository.findUltimosTurnos(60);
    }

    public Mono<TurnoCaja> obtenerTurnoPorId(Long id) {
        return turnoCajaRepository.findById(id)
                .switchIfEmpty(Mono.error(DomainException.notFound("Turno de caja no encontrado: " + id)));
    }

    public Mono<Void> notificarActualizacionCajaEnVivo() {
        return obtenerEstadoCajaVivo()
                .doOnNext(this::emitirEventoCaja)
                .then();
    }

    private Mono<Void> revocarSesionesDeMeseros() {
        return usuarioRepository.incrementTokenVersionByRole("MESERO")
                .flatMap(tokenVersionCacheGateway::invalidarUsuario)
                .then();
    }

    private Mono<List<Pedido>> calcularPedidosPagadosDeTurno(Long turnoId) {
        return pedidoRepository.findByEstadosOrderByFechaAsc(List.of(
                        EstadoPedido.PREPARANDO,
                        EstadoPedido.CONFIRMADO,
                        EstadoPedido.LISTO_DESPACHO,
                        EstadoPedido.EN_CAMINO,
                        EstadoPedido.ENTREGADO_EN_MESA,
                        EstadoPedido.MESA_ATENDIDA,
                        EstadoPedido.ENTREGADO
                ))
                .filter(p -> turnoId.equals(p.turnoCajaId()) && p.estaPagado())
                .collectList();
    }

    private EstadoCajaVivo construirEstadoConTurno(TurnoCaja turno,
                                                   List<Pedido> sinTurno,
                                                   List<Pedido> operativos,
                                                   List<Egreso> egresos,
                                                   List<Pedido> pagadosTurno) {
        BigDecimal base = scale(turno.baseInicial());

        BigDecimal ventasEfectivoLocal = BigDecimal.ZERO;
        BigDecimal ventasEfectivoDomicilios = BigDecimal.ZERO;
        BigDecimal ventasDigitales = BigDecimal.ZERO;

        for (Pedido p : pagadosTurno) {
            String metodo = p.factura() != null && p.factura().metodoPagoReal() != null
                    ? p.factura().metodoPagoReal()
                    : (p.metodoPago() != null ? p.metodoPago().name() : MetodoPago.EFECTIVO.name());

            if (MetodoPago.EFECTIVO.name().equalsIgnoreCase(metodo)) {
                if (p.tipoServicioEfectivo() == TipoServicio.DOMICILIO) {
                    ventasEfectivoDomicilios = ventasEfectivoDomicilios.add(scale(p.total()));
                } else {
                    ventasEfectivoLocal = ventasEfectivoLocal.add(scale(p.total()));
                }
            } else {
                ventasDigitales = ventasDigitales.add(scale(p.total()));
            }
        }

        List<EstadoCajaVivo.VueltaEnCalleItem> detalleVueltas = operativos.stream()
                .filter(p -> p.vueltasEntregadas()
                        && p.estado() == EstadoPedido.EN_CAMINO
                        && p.cambioEntregar() != null
                        && p.cambioEntregar().compareTo(BigDecimal.ZERO) > 0)
                .map(p -> new EstadoCajaVivo.VueltaEnCalleItem(
                        p.id(),
                        p.factura() != null ? p.factura().numeroFactura() : ("ORD-" + p.id()),
                        p.clienteNombre(),
                        scale(p.cambioEntregar())
                ))
                .toList();

        BigDecimal vueltasEnCalle = detalleVueltas.stream()
                .map(EstadoCajaVivo.VueltaEnCalleItem::cambioEntregar)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        BigDecimal gastosEfectivoCaja = egresos.stream()
                .filter(e -> turno.id().equals(e.turnoCajaId()) && e.pagadoConCaja())
                .map(e -> scale(e.monto()))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        BigDecimal efectivoEsperado = base
                .add(ventasEfectivoLocal)
                .add(ventasEfectivoDomicilios)
                .subtract(vueltasEnCalle)
                .subtract(gastosEfectivoCaja)
                .setScale(2, RoundingMode.HALF_UP);

        BigDecimal totalVendido = ventasEfectivoLocal
                .add(ventasEfectivoDomicilios)
                .add(ventasDigitales)
                .setScale(2, RoundingMode.HALF_UP);

        int sinCobrar = (int) operativos.stream()
                .filter(p -> p.estado() != EstadoPedido.CANCELADO && !p.estaPagado())
                .count();

        int transfPorConfirmar = (int) operativos.stream()
                .filter(p -> p.tipoServicioEfectivo() == TipoServicio.DOMICILIO
                        && p.estado() == EstadoPedido.ENTREGADO
                        && !p.estaPagado())
                .count();

        BigDecimal montoSinTurno = sinTurno.stream()
                .map(p -> scale(p.total()))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        return EstadoCajaVivo.builder()
                .cajaAbierta(true)
                .turno(turno)
                .baseInicial(base)
                .ventasEfectivoLocal(ventasEfectivoLocal)
                .ventasEfectivoDomicilios(ventasEfectivoDomicilios)
                .vueltasEnCalle(vueltasEnCalle)
                .gastosEfectivoCaja(gastosEfectivoCaja)
                .reversosEfectivo(BigDecimal.ZERO)
                .efectivoEsperadoCajon(efectivoEsperado)
                .ventasDigitales(ventasDigitales)
                .totalVendidoTurno(totalVendido)
                .cantidadPedidosPagados(pagadosTurno.size())
                .pagosSinTurnoPendientesCantidad(sinTurno.size())
                .pagosSinTurnoPendientesMonto(montoSinTurno)
                .detalleVueltasEnCalle(detalleVueltas)
                .pedidosSinCobrarActivos(sinCobrar)
                .transferenciasPorConfirmar(transfPorConfirmar)
                .build();
    }

    private EstadoCajaVivo construirEstadoSinTurno(List<Pedido> sinTurno, List<Pedido> operativos) {
        BigDecimal montoSinTurno = sinTurno.stream()
                .map(p -> scale(p.total()))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        int sinCobrar = (int) operativos.stream()
                .filter(p -> p.estado() != EstadoPedido.CANCELADO && !p.estaPagado())
                .count();

        int transfPorConfirmar = (int) operativos.stream()
                .filter(p -> p.tipoServicioEfectivo() == TipoServicio.DOMICILIO
                        && p.estado() == EstadoPedido.ENTREGADO
                        && !p.estaPagado())
                .count();

        return EstadoCajaVivo.builder()
                .cajaAbierta(false)
                .turno(null)
                .baseInicial(BigDecimal.ZERO)
                .ventasEfectivoLocal(BigDecimal.ZERO)
                .ventasEfectivoDomicilios(BigDecimal.ZERO)
                .vueltasEnCalle(BigDecimal.ZERO)
                .gastosEfectivoCaja(BigDecimal.ZERO)
                .reversosEfectivo(BigDecimal.ZERO)
                .efectivoEsperadoCajon(BigDecimal.ZERO)
                .ventasDigitales(BigDecimal.ZERO)
                .totalVendidoTurno(BigDecimal.ZERO)
                .cantidadPedidosPagados(0)
                .pagosSinTurnoPendientesCantidad(sinTurno.size())
                .pagosSinTurnoPendientesMonto(montoSinTurno)
                .detalleVueltasEnCalle(List.of())
                .pedidosSinCobrarActivos(sinCobrar)
                .transferenciasPorConfirmar(transfPorConfirmar)
                .build();
    }

    private void emitirEventoCaja(EstadoCajaVivo vivo) {
        String id = vivo.turno() != null && vivo.turno().id() != null
                ? String.valueOf(vivo.turno().id())
                : "estado-caja";
        operacionStreamGateway.emitir(OperacionStreamGateway.EVENTO_CAJA, id, vivo);
    }

    private BigDecimal scale(BigDecimal val) {
        return val != null ? val.setScale(2, RoundingMode.HALF_UP) : BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
    }
}
