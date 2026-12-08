package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.DisponibilidadRequest;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.usecase.catalogo.ProductoUseCase;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class ProductoHandler {

    private final ProductoUseCase productoUseCase;

    public Mono<ServerResponse> findAll(ServerRequest request) {
        return productoUseCase.findAll()
                .collectList()
                .flatMap(list -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(list));
    }

    public Mono<ServerResponse> findById(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return productoUseCase.findById(id)
                .flatMap(p -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(p));
    }

    public Mono<ServerResponse> create(ServerRequest request) {
        return request.bodyToMono(Producto.class)
                .flatMap(productoUseCase::save)
                .flatMap(saved -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(saved));
    }

    public Mono<ServerResponse> update(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(Producto.class)
                .flatMap(body -> productoUseCase.update(id, body))
                .flatMap(updated -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(updated));
    }

    public Mono<ServerResponse> cambiarDisponibilidad(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.bodyToMono(DisponibilidadRequest.class)
                .flatMap(body -> {
                    if (body.disponible() == null) {
                        return Mono.error(DomainException.badRequest("El campo 'disponible' es requerido"));
                    }
                    return productoUseCase.cambiarDisponibilidad(id, body.disponible());
                })
                .flatMap(updated -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(updated));
    }

    public Mono<ServerResponse> uploadImagen(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return request.multipartData()
                .flatMap(parts -> {
                    var part = parts.getFirst("file");
                    if (!(part instanceof FilePart filePart)) {
                        return Mono.error(DomainException.badRequest("Debe adjuntar el archivo en el campo 'file'"));
                    }
                    String contentType = filePart.headers().getContentType() != null
                            ? filePart.headers().getContentType().toString()
                            : MediaType.APPLICATION_OCTET_STREAM_VALUE;

                    return DataBufferUtils.join(filePart.content())
                            .flatMap(dataBuffer -> {
                                byte[] bytes = new byte[dataBuffer.readableByteCount()];
                                dataBuffer.read(bytes);
                                DataBufferUtils.release(dataBuffer);
                                return productoUseCase.uploadImagen(id, filePart.filename(), contentType, bytes);
                            });
                })
                .flatMap(updated -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(updated));
    }

    public Mono<ServerResponse> delete(ServerRequest request) {
        Long id = parseId(request.pathVariable("id"));
        return productoUseCase.delete(id)
                .then(ServerResponse.noContent().build());
    }

    private Long parseId(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException ex) {
            throw DomainException.badRequest("Identificador inválido: " + raw);
        }
    }
}
