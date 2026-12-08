package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.ActualizarEstadoPedidoRequest;
import com.ecommerce.webflux.api.dto.ApiDtos.CrearVentaRequest;
import com.ecommerce.webflux.api.dto.ApiDtos.FacturaResponse;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.OrigenCanal;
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
                            : (authEmail.isBlank() ? null : authEmail);

                    List<PedidoUseCase.ItemSolicitud> items = body.items() == null ? List.of() : body.items().stream()
                            .map(i -> new PedidoUseCase.ItemSolicitud(i.productoId(), i.cantidad(), i.especificaciones()))
                            .toList();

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
                .flatMap(res -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(res));
    }

    public Mono<ServerResponse> obtenerFactura(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return ReactiveSecurityContextHolder.getContext()
                .map(SecurityContext::getAuthentication)
                .switchIfEmpty(Mono.error(DomainException.unauthorized("Autenticación requerida")))
                .flatMap(auth -> {
                    boolean isAdmin = auth.getAuthorities().stream()
                            .anyMatch(a -> "ROLE_ADMIN".equals(a.getAuthority()));
                    return pedidoUseCase.obtenerFacturaPorPedido(id, auth.getName(), isAdmin);
                })
                .map(FacturaResponse::fromDomain)
                .flatMap(res -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(res));
    }

    public Mono<ServerResponse> listarPedidosCocina(ServerRequest request) {
        return pedidoUseCase.listarPedidosCocina()
                .map(FacturaResponse::fromDomain)
                .collectList()
                .flatMap(list -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(list));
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
                .flatMap(res -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(res));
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
                .flatMap(res -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(res));
    }

    private Long parseId(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException ex) {
            throw DomainException.badRequest("Identificador inválido: " + raw);
        }
    }
}
