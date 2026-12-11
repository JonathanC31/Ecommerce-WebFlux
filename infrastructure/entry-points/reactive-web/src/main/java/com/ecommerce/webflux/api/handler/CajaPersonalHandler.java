package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.*;
import com.ecommerce.webflux.api.security.AuthenticatedActor;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.OrigenCanal;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import com.ecommerce.webflux.usecase.caja.CajaUseCase;
import com.ecommerce.webflux.usecase.pedido.PedidoUseCase;
import com.ecommerce.webflux.usecase.personal.PersonalUseCase;
import com.ecommerce.webflux.usecase.salon.SalonUseCase;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.List;

@Component
@RequiredArgsConstructor
public class CajaPersonalHandler {

    private final CajaUseCase cajaUseCase;
    private final PedidoUseCase pedidoUseCase;
    private final SalonUseCase salonUseCase;
    private final PersonalUseCase personalUseCase;

    /* ── Salón: Mesas y Chips de Meseros ── */

    public Mono<ServerResponse> listarMesasSalon(ServerRequest request) {
        return salonUseCase.listarMesasConEstado()
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> actualizarMesaPlano(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(ActualizarMesaPlanoRequest.class)
                .flatMap(body -> salonUseCase.actualizarPlanoMesa(
                        id,
                        body.posX(),
                        body.posZ(),
                        body.rotacion(),
                        body.capacidad(),
                        body.activa()
                ))
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> listarMeserosChips(ServerRequest request) {
        return personalUseCase.listarMeserosActivos()
                .map(MeseroChipResponse::fromDomain)
                .collectList()
                .flatMap(this::okJson);
    }

    /* ── Caja: Turno Diario y Gastos ── */

    public Mono<ServerResponse> estadoTurnoActual(ServerRequest request) {
        return cajaUseCase.obtenerEstadoCajaVivo()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> abrirTurno(ServerRequest request) {
        return Mono.zip(request.bodyToMono(AbrirTurnoCajaRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> cajaUseCase.abrirCaja(
                        tuple.getT2().userId(),
                        tuple.getT2().nombre(),
                        tuple.getT1().baseInicial(),
                        tuple.getT1().observaciones()
                ))
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> cerrarTurno(ServerRequest request) {
        Mono<CerrarTurnoCajaRequest> bodyMono = request.bodyToMono(CerrarTurnoCajaRequest.class)
                .defaultIfEmpty(new CerrarTurnoCajaRequest(null, null));

        return Mono.zip(bodyMono, AuthenticatedActor.current())
                .flatMap(tuple -> cajaUseCase.cerrarCaja(
                        tuple.getT2().userId(),
                        tuple.getT2().nombre(),
                        tuple.getT1().efectivoContado(),
                        tuple.getT1().observaciones()
                ))
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> registrarGastoCaja(ServerRequest request) {
        return request.bodyToMono(CrearEgresoRequest.class)
                .flatMap(body -> cajaUseCase.registrarGastoCaja(
                        body.descripcion(),
                        body.monto(),
                        body.categoria(),
                        body.pagadoConCaja() == null || body.pagadoConCaja()
                ))
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> listarTurnosHistorial(ServerRequest request) {
        return cajaUseCase.listarHistorialTurnos()
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> obtenerTurnoPorId(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return cajaUseCase.obtenerTurnoPorId(id)
                .flatMap(this::okJson);
    }

    /* ── Caja: Pedidos Operativos, Para Llevar, Cobros y Anulaciones ── */

    public Mono<ServerResponse> listarPedidosOperativosCaja(ServerRequest request) {
        return pedidoUseCase.listarPedidosOperativosCaja()
                .map(FacturaResponse::fromDomain)
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> crearPedidoParaLlevar(ServerRequest request) {
        return Mono.zip(request.bodyToMono(CrearPedidoParaLlevarRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> {
                    CrearPedidoParaLlevarRequest body = tuple.getT1();
                    AuthenticatedActor actor = tuple.getT2();

                    List<PedidoUseCase.ItemSolicitud> items = body.items() == null ? List.of() : body.items().stream()
                            .map(i -> new PedidoUseCase.ItemSolicitud(i.productoId(), i.cantidad(), i.especificaciones()))
                            .toList();

                    PedidoUseCase.CrearPedidoOperativoCommand cmd = new PedidoUseCase.CrearPedidoOperativoCommand(
                            TipoServicio.PARA_LLEVAR,
                            body.numeroMesaEspera(),
                            body.referenciaCliente(),
                            body.clienteNombre(),
                            null,
                            null,
                            null,
                            null,
                            body.indicacionesEntrega(),
                            body.metodoPago() != null ? body.metodoPago() : MetodoPago.EFECTIVO,
                            body.montoRecibido(),
                            actor.userId(),
                            actor.nombre(),
                            OrigenCanal.CAJA,
                            items
                    );
                    return pedidoUseCase.crearPedidoOperativo(cmd);
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> pasarParaLlevarAEspera(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return pedidoUseCase.pasarParaLlevarAEspera(id)
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> entregarParaLlevar(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        Mono<EntregarParaLlevarRequest> bodyMono = request.bodyToMono(EntregarParaLlevarRequest.class)
                .defaultIfEmpty(new EntregarParaLlevarRequest(null, null));

        return Mono.zip(bodyMono, AuthenticatedActor.current())
                .flatMap(tuple -> {
                    EntregarParaLlevarRequest body = tuple.getT1();
                    PedidoUseCase.PagoSolicitud pago = body.metodoPago() != null
                            ? new PedidoUseCase.PagoSolicitud(body.metodoPago(), body.montoRecibido())
                            : null;
                    return pedidoUseCase.entregarParaLlevar(id, pago, tuple.getT2().nombre());
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> pagarPedido(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return Mono.zip(request.bodyToMono(PagarPedidoRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> pedidoUseCase.registrarPagoPedido(
                        id,
                        new PedidoUseCase.PagoSolicitud(tuple.getT1().metodoPago(), tuple.getT1().montoRecibido()),
                        tuple.getT2().nombre()
                ))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> actualizarPagaCon(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(PagaConRequest.class)
                .flatMap(body -> pedidoUseCase.actualizarPagaCon(id, body.montoRecibido()))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> eliminarItemDePedido(ServerRequest request) {
        Long pedidoId = parseId(request.pathVariable("id"));
        Long detalleId = parseId(request.pathVariable("detalleId"));
        return pedidoUseCase.eliminarDetallePedido(pedidoId, detalleId)
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> cancelarPedido(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return Mono.zip(request.bodyToMono(CancelarPedidoRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> pedidoUseCase.cancelarPedido(id, tuple.getT1().motivo(), tuple.getT2().nombre()))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> listarSolicitudesAnulacion(ServerRequest request) {
        return pedidoUseCase.listarSolicitudesAnulacionPendientes()
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> resolverSolicitudAnulacion(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return Mono.zip(request.bodyToMono(ResolverSolicitudRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> pedidoUseCase.resolverSolicitudAnulacion(
                        id,
                        tuple.getT1().aprobar(),
                        tuple.getT2().nombre()
                ))
                .flatMap(this::okJson);
    }

    /* ── Administración: Personal y Horario Laboral (08:00 – 23:00) ── */

    public Mono<ServerResponse> listarPersonal(ServerRequest request) {
        return personalUseCase.listarPersonal()
                .map(StaffSummaryResponse::fromDomain)
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> crearPersonal(ServerRequest request) {
        return request.bodyToMono(CrearStaffRequest.class)
                .flatMap(body -> personalUseCase.crearPersonal(
                        body.username(),
                        body.nombre(),
                        body.password(),
                        body.rol()
                ))
                .map(StaffSummaryResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> actualizarPersonal(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(ActualizarStaffRequest.class)
                .flatMap(body -> personalUseCase.actualizarPersonal(
                        id,
                        body.nombre(),
                        body.rol(),
                        body.enabled(),
                        body.password()
                ))
                .map(StaffSummaryResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> obtenerHorario(ServerRequest request) {
        return personalUseCase.obtenerHorarioLaboral()
                .map(h -> new HorarioLaboralDto(h.inicio(), h.fin()))
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> actualizarHorario(ServerRequest request) {
        return request.bodyToMono(HorarioLaboralDto.class)
                .flatMap(body -> personalUseCase.actualizarHorarioLaboral(body.inicio(), body.fin()))
                .map(h -> new HorarioLaboralDto(h.inicio(), h.fin()))
                .flatMap(this::okJson);
    }

    private Mono<ServerResponse> okJson(Object body) {
        return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body);
    }

    private Long parseId(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException ex) {
            throw DomainException.badRequest("Identificador inválido: " + raw);
        }
    }
}
