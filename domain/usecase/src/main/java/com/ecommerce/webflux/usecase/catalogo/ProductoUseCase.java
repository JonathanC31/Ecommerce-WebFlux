package com.ecommerce.webflux.usecase.catalogo;

import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.producto.gateways.ImagenStorageGateway;
import com.ecommerce.webflux.model.producto.gateways.ProductoCacheGateway;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

@RequiredArgsConstructor
public class ProductoUseCase {

    private final ProductoRepository productoRepository;
    private final ProductoCacheGateway productoCacheGateway;
    private final ImagenStorageGateway imagenStorageGateway;

    public Flux<Producto> findAll() {
        return productoCacheGateway.getCatalogoCacheado()
                .onErrorResume(err -> Flux.empty())
                .switchIfEmpty(Flux.defer(() -> productoRepository.findAll()
                        .collectList()
                        .flatMapMany(lista -> productoCacheGateway.guardarCatalogo(lista)
                                .onErrorResume(err -> Mono.empty())
                                .thenMany(Flux.fromIterable(lista)))));
    }

    public Flux<Producto> findAllDisponibles() {
        return findAll().filter(Producto::estaDisponible);
    }

    public Mono<Producto> findById(Long id) {
        return productoRepository.findById(id)
                .switchIfEmpty(Mono.error(DomainException.notFound("Producto no encontrado: " + id)));
    }

    public Mono<Producto> save(Producto producto) {
        validarProducto(producto);
        Producto normalizado = producto.toBuilder()
                .id(null)
                .nombre(producto.nombre().trim())
                .categoria(producto.categoria().trim())
                .disponible(producto.disponible() == null ? Boolean.TRUE : producto.disponible())
                .build();
        return productoRepository.save(normalizado)
                .flatMap(saved -> invalidarCacheSilencioso().thenReturn(saved));
    }

    public Mono<Producto> update(Long id, Producto cambios) {
        validarProducto(cambios);
        return findById(id)
                .flatMap(existente -> {
                    Producto actualizado = existente.toBuilder()
                            .nombre(cambios.nombre().trim())
                            .categoria(cambios.categoria().trim())
                            .precioUnitario(cambios.precioUnitario())
                            .imagenUrl(cambios.imagenUrl() != null ? cambios.imagenUrl() : existente.imagenUrl())
                            .disponible(cambios.disponible() != null ? cambios.disponible() : existente.estaDisponible())
                            .build();
                    return productoRepository.save(actualizado);
                })
                .flatMap(saved -> invalidarCacheSilencioso().thenReturn(saved));
    }

    public Mono<Producto> cambiarDisponibilidad(Long id, boolean disponible) {
        return findById(id)
                .flatMap(existente -> productoRepository.save(existente.toBuilder()
                        .disponible(disponible)
                        .build()))
                .flatMap(saved -> invalidarCacheSilencioso().thenReturn(saved));
    }

    public Mono<Producto> uploadImagen(Long id, String fileName, String contentType, byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return Mono.error(DomainException.badRequest("El archivo de imagen está vacío"));
        }
        return findById(id)
                .flatMap(existente -> imagenStorageGateway.uploadImage(fileName, contentType, bytes)
                        .flatMap(url -> productoRepository.save(existente.toBuilder()
                                .imagenUrl(url)
                                .build())))
                .flatMap(saved -> invalidarCacheSilencioso().thenReturn(saved));
    }

    public Mono<Void> delete(Long id) {
        return findById(id)
                .then(productoRepository.deleteById(id))
                .then(invalidarCacheSilencioso());
    }

    private void validarProducto(Producto producto) {
        if (producto == null || producto.nombre() == null || producto.nombre().isBlank()) {
            throw DomainException.badRequest("El nombre del producto es obligatorio");
        }
        if (producto.categoria() == null || producto.categoria().isBlank()) {
            throw DomainException.badRequest("La categoría del producto es obligatoria");
        }
        if (producto.precioUnitario() == null || producto.precioUnitario().compareTo(BigDecimal.ZERO) <= 0) {
            throw DomainException.badRequest("El precio unitario debe ser mayor a cero");
        }
    }

    private Mono<Void> invalidarCacheSilencioso() {
        return productoCacheGateway.invalidarCatalogo()
                .onErrorResume(err -> Mono.empty());
    }
}
