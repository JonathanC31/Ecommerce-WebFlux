package com.ecommerce.webflux.api.config;

import com.ecommerce.webflux.model.exception.DomainException;
import lombok.RequiredArgsConstructor;
import lombok.extern.java.Log;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebExceptionHandler;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.logging.Level;

@Log
@Component
@Order(-2)
@RequiredArgsConstructor
public class GlobalErrorExceptionHandler implements WebExceptionHandler {

    private final JsonMapper jsonMapper;

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }

        HttpStatus status = HttpStatus.INTERNAL_SERVER_ERROR;
        String code = "INTERNAL_ERROR";
        String message = "Ocurrió un error interno procesando la solicitud";

        if (ex instanceof DomainException domainEx) {
            HttpStatus resolved = HttpStatus.resolve(domainEx.getStatus());
            status = resolved != null ? resolved : HttpStatus.BAD_REQUEST;
            code = domainEx.getCode();
            message = domainEx.getMessage();
        } else if (ex instanceof ResponseStatusException rse) {
            HttpStatus resolved = HttpStatus.resolve(rse.getStatusCode().value());
            status = resolved != null ? resolved : HttpStatus.BAD_REQUEST;
            code = status.name();
            message = rse.getReason() != null ? rse.getReason() : status.getReasonPhrase();
        } else {
            log.log(Level.SEVERE, "Error no controlado en petición [" + exchange.getRequest().getPath() + "]", ex);
        }

        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);

        Map<String, Object> payload = Map.of(
                "code", code,
                "message", message,
                "status", status.value(),
                "timestamp", OffsetDateTime.now().toString()
        );

        byte[] bytes = jsonMapper.writeValueAsBytes(payload);
        return exchange.getResponse()
                .writeWith(Mono.just(exchange.getResponse().bufferFactory().wrap(bytes)));
    }
}
