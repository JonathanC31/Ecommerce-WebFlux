package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.CrearEgresoRequest;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.usecase.contabilidad.ContabilidadUseCase;
import com.ecommerce.webflux.usecase.contabilidad.ReportesUseCase;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;

@Component
@RequiredArgsConstructor
public class ContabilidadReportesHandler {

    private final ContabilidadUseCase contabilidadUseCase;
    private final ReportesUseCase reportesUseCase;

    public Mono<ServerResponse> listarEgresos(ServerRequest request) {
        return contabilidadUseCase.listarEgresos()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> registrarEgreso(ServerRequest request) {
        return request.bodyToMono(CrearEgresoRequest.class)
                .flatMap(body -> contabilidadUseCase.registrarEgreso(body.descripcion(), body.monto(), body.categoria()))
                .flatMap(saved -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(saved));
    }

    public Mono<ServerResponse> eliminarEgreso(ServerRequest request) {
        Long id;
        try {
            id = Long.parseLong(request.pathVariable("id"));
        } catch (NumberFormatException ex) {
            throw DomainException.badRequest("Identificador inválido");
        }
        return contabilidadUseCase.eliminarEgreso(id)
                .then(ServerResponse.noContent().build());
    }

    public Mono<ServerResponse> listarVentas(ServerRequest request) {
        return reportesUseCase.listarVentas()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> resumenVentas(ServerRequest request) {
        return reportesUseCase.obtenerResumenVentas()
                .flatMap(res -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(res));
    }

    public Mono<ServerResponse> productosMasVendidos(ServerRequest request) {
        return reportesUseCase.productosMasVendidos()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> ventasSemanales(ServerRequest request) {
        return reportesUseCase.ventasSemanalesDelMes()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> listarFacturas(ServerRequest request) {
        return reportesUseCase.listarFacturas()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> resumenFacturacion(ServerRequest request) {
        return reportesUseCase.obtenerResumenFacturacion()
                .flatMap(res -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(res));
    }

    public Mono<ServerResponse> resumenContabilidad(ServerRequest request) {
        return reportesUseCase.obtenerResumenContabilidad()
                .flatMap(res -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(res));
    }

    public Mono<ServerResponse> movimientosContables(ServerRequest request) {
        return reportesUseCase.listarMovimientosContables()
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }

    public Mono<ServerResponse> resumenSemanalContabilidad(ServerRequest request) {
        LocalDate fechaRef = request.queryParam("semana")
                .filter(s -> !s.isBlank())
                .map(raw -> {
                    try {
                        return LocalDate.parse(raw.trim());
                    } catch (DateTimeParseException ex) {
                        throw DomainException.badRequest("Formato de fecha inválido (use YYYY-MM-DD): " + raw);
                    }
                })
                .orElse(null);

        return reportesUseCase.obtenerResumenSemanal(fechaRef)
                .flatMap(res -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(res));
    }

    public Mono<ServerResponse> ultimasSemanasContabilidad(ServerRequest request) {
        int n = request.queryParam("n")
                .map(raw -> {
                    try {
                        return Integer.parseInt(raw.trim());
                    } catch (NumberFormatException ex) {
                        return 8;
                    }
                })
                .orElse(8);

        return reportesUseCase.listarUltimasSemanas(n)
                .collectList()
                .flatMap(list -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(list));
    }
}
