package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.*;
import com.ecommerce.webflux.api.security.AuthenticatedActor;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.OrigenCanal;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import com.ecommerce.webflux.usecase.pedido.PedidoUseCase;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

@Component
@RequiredArgsConstructor
public class PedidoHandler {

    private final PedidoUseCase pedidoUseCase;

    /* ── Tienda pública / Domicilios Web ── */

    public Mono<ServerResponse> crearVenta(ServerRequest request) {
        Mono<String> authEmailMono = ReactiveSecurityContextHolder.getContext()
                .map(SecurityContext::getAuthentication)
                .filter(Authentication::isAuthenticated)
                .map(Authentication::getName)
                .defaultIfEmpty("");

        return Mono.zip(request.bodyToMono(CrearVentaRequest.class), authEmailMono)
                .flatMap(tuple -> {
                    CrearVentaRequest body = tuple.getT1();
                    String authEmail = tuple.getT2();
                    String emailFinal = (body.clienteEmail() != null && !body.clienteEmail().isBlank())
                            ? body.clienteEmail()
                            : (authEmail.isBlank() || !authEmail.contains("@") ? null : authEmail);

                    List<PedidoUseCase.ItemSolicitud> items = mapItems(body.items());

                    PedidoUseCase.CrearPedidoCommand cmd = new PedidoUseCase.CrearPedidoCommand(
                            body.clienteNombre(),
                            emailFinal,
                            body.clienteTelefono(),
                            body.clienteDireccion(),
                            body.barrioEntrega(),
                            body.descripcionUbicacion(),
                            body.indicacionesEntrega(),
                            body.metodoPago(),
                            body.montoRecibido(),
                            OrigenCanal.WEB,
                            items
                    );
                    return pedidoUseCase.crearPedido(cmd);
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> obtenerFactura(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return AuthenticatedActor.current()
                .switchIfEmpty(Mono.error(DomainException.unauthorized("Autenticación requerida")))
                .flatMap(actor -> pedidoUseCase.obtenerFacturaPorPedido(id, actor.identificador(), actor.isStaff()))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    /* ── Bus SSE de Operación y Stream de Cocina ── */

    public Mono<ServerResponse> streamOperacion(ServerRequest request) {
        Flux<ServerSentEvent<Object>> updates = pedidoUseCase.streamOperacion()
                .map(ev -> {
                    Object payload = ev.data() instanceof Pedido pedido
                            ? FacturaResponse.fromDomain(pedido)
                            : ev.data();
                    return ServerSentEvent.builder()
                            .event(ev.tipo())
                            .id(ev.id())
                            .data(payload)
                            .build();
                });

        Flux<ServerSentEvent<Object>> heartbeat = Flux.interval(Duration.ofSeconds(20))
                .map(tick -> ServerSentEvent.builder()
                        .comment("keep-alive")
                        .build());

        return ServerResponse.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(BodyInserters.fromServerSentEvents(Flux.merge(updates, heartbeat)));
    }

    public Mono<ServerResponse> listarPedidosCocina(ServerRequest request) {
        return pedidoUseCase.listarPedidosCocina()
                .map(FacturaResponse::fromDomain)
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> streamPedidosCocina(ServerRequest request) {
        Flux<ServerSentEvent<FacturaResponse>> updates = pedidoUseCase.streamPedidosCocina()
                .map(FacturaResponse::fromDomain)
                .map(dto -> ServerSentEvent.<FacturaResponse>builder()
                        .event("pedido-actualizado")
                        .id(String.valueOf(dto.ventaId()))
                        .data(dto)
                        .build());

        Flux<ServerSentEvent<FacturaResponse>> heartbeat = Flux.interval(Duration.ofSeconds(20))
                .map(tick -> ServerSentEvent.<FacturaResponse>builder()
                        .comment("keep-alive")
                        .build());

        return ServerResponse.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(BodyInserters.fromServerSentEvents(Flux.merge(updates, heartbeat)));
    }

    public Mono<ServerResponse> marcarPedidoEntregado(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return pedidoUseCase.marcarPedidoEntregado(id)
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> actualizarEstadoCocina(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(ActualizarEstadoPedidoRequest.class)
                .flatMap(body -> {
                    if (body.estado() == null || body.estado().isBlank()) {
                        return Mono.error(DomainException.badRequest("El campo 'estado' es obligatorio"));
                    }
                    try {
                        EstadoPedido nuevo = EstadoPedido.valueOf(body.estado().trim().toUpperCase());
                        return pedidoUseCase.actualizarEstadoCocina(id, nuevo);
                    } catch (IllegalArgumentException ex) {
                        return Mono.error(DomainException.badRequest("Estado inválido: " + body.estado()));
                    }
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    /* ── Módulo de Salón / Meseros ── */

    public Mono<ServerResponse> crearPedidoSalon(ServerRequest request) {
        return Mono.zip(request.bodyToMono(CrearPedidoSalonRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> {
                    CrearPedidoSalonRequest body = tuple.getT1();
                    AuthenticatedActor actor = tuple.getT2();

                    PedidoUseCase.CrearPedidoOperativoCommand cmd = new PedidoUseCase.CrearPedidoOperativoCommand(
                            TipoServicio.MESA,
                            body.numeroMesa(),
                            body.referenciaCliente(),
                            body.numeroMesa() != null ? "Mesa " + body.numeroMesa() : "Salón",
                            null,
                            null,
                            null,
                            null,
                            body.indicacionesEntrega(),
                            MetodoPago.EFECTIVO,
                            null,
                            actor.userId(),
                            actor.nombre(),
                            OrigenCanal.SALON,
                            mapItems(body.items())
                    );
                    return pedidoUseCase.crearPedidoOperativo(cmd);
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> listarPedidosSalonActivos(ServerRequest request) {
        String meseroParam = request.queryParam("meseroId").orElse("");
        boolean soloMios = "true".equalsIgnoreCase(request.queryParam("mios").orElse("false"));

        return AuthenticatedActor.current()
                .flatMap(actor -> {
                    Long filtroId = null;
                    if (soloMios && actor.userId() != null) {
                        filtroId = actor.userId();
                    } else if (!meseroParam.isBlank()) {
                        filtroId = parseId(meseroParam);
                    }
                    return pedidoUseCase.listarPedidosSalonActivos(filtroId)
                            .map(FacturaResponse::fromDomain)
                            .collectList();
                })
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> agregarItemsAPedido(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return Mono.zip(request.bodyToMono(AgregarItemsRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> pedidoUseCase.agregarRondaItems(
                        id,
                        mapItems(tuple.getT1().items()),
                        tuple.getT2().userId(),
                        tuple.getT2().nombre()
                ))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> marcarEntregadoEnMesa(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return AuthenticatedActor.current()
                .flatMap(actor -> pedidoUseCase.marcarEntregadoEnMesa(id, actor.userId(), actor.nombre()))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> marcarMesaAtendida(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return pedidoUseCase.marcarMesaAtendida(id)
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> solicitarAnulacionMesero(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return Mono.zip(request.bodyToMono(SolicitudAnulacionRequest.class), AuthenticatedActor.current())
                .flatMap(tuple -> pedidoUseCase.solicitarAnulacionMesero(
                        id,
                        tuple.getT2().userId(),
                        tuple.getT2().nombre(),
                        tuple.getT1().motivo()
                ))
                .flatMap(this::okJson);
    }

    /* ── Módulo de Domiciliarios ── */

    public Mono<ServerResponse> listarDomiciliosActivos(ServerRequest request) {
        return pedidoUseCase.listarDomiciliosActivos()
                .map(FacturaResponse::fromDomain)
                .collectList()
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> despacharDomicilioEnCamino(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return AuthenticatedActor.current()
                .flatMap(actor -> pedidoUseCase.despacharDomicilioEnCamino(id, actor.userId(), actor.nombre()))
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    public Mono<ServerResponse> entregarDomicilio(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        Mono<EntregarDomicilioRequest> bodyMono = request.bodyToMono(EntregarDomicilioRequest.class)
                .defaultIfEmpty(new EntregarDomicilioRequest(false, false, null));

        return Mono.zip(bodyMono, AuthenticatedActor.current())
                .flatMap(tuple -> {
                    EntregarDomicilioRequest body = tuple.getT1();
                    AuthenticatedActor actor = tuple.getT2();
                    return pedidoUseCase.entregarDomicilio(
                            id,
                            new PedidoUseCase.ConfirmacionEntregaDomicilio(
                                    body.cobradoEfectivo(),
                                    body.transferenciaPendiente(),
                                    body.montoRecibidoEfectivo()
                            ),
                            actor.userId(),
                            actor.nombre()
                    );
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(this::okJson);
    }

    private List<PedidoUseCase.ItemSolicitud> mapItems(List<DetalleVentaRequest> raw) {
        if (raw == null) {
            return List.of();
        }
        return raw.stream()
                .map(i -> new PedidoUseCase.ItemSolicitud(i.productoId(), i.cantidad(), i.especificaciones()))
                .toList();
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
