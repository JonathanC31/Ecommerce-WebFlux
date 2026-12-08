package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import com.ecommerce.webflux.r2dbc.entity.ProductoData;
import com.ecommerce.webflux.r2dbc.repository.ProductoDataRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
@RequiredArgsConstructor
public class ProductoR2dbcAdapter implements ProductoRepository {

    private final ProductoDataRepository repository;

    @Override
    public Flux<Producto> findAll() {
        return repository.findAllByOrderByIdAsc().map(this::toDomain);
    }

    @Override
    public Flux<Producto> findAllDisponibles() {
        return repository.findByDisponibleTrueOrderByIdAsc().map(this::toDomain);
    }

    @Override
    public Mono<Producto> findById(Long id) {
        return repository.findById(id).map(this::toDomain);
    }

    @Override
    public Mono<Producto> save(Producto producto) {
        ProductoData data = ProductoData.builder()
                .id(producto.id())
                .nombre(producto.nombre())
                .categoria(producto.categoria())
                .precioUnitario(producto.precioUnitario())
                .imagenUrl(producto.imagenUrl())
                .disponible(producto.estaDisponible())
                .build();
        return repository.save(data).map(this::toDomain);
    }

    @Override
    public Mono<Void> deleteById(Long id) {
        return repository.deleteById(id);
    }

    private Producto toDomain(ProductoData d) {
        return Producto.builder()
                .id(d.getId())
                .nombre(d.getNombre())
                .categoria(d.getCategoria())
                .precioUnitario(d.getPrecioUnitario())
                .imagenUrl(d.getImagenUrl())
                .disponible(d.getDisponible() == null || d.getDisponible())
                .build();
    }
}
