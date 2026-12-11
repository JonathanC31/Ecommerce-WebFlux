package com.ecommerce.webflux.usecase.contabilidad;

import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.contabilidad.CategoriaEgreso;
import com.ecommerce.webflux.model.contabilidad.Egreso;
import com.ecommerce.webflux.model.contabilidad.gateways.EgresoRepository;
import com.ecommerce.webflux.model.exception.DomainException;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;

@RequiredArgsConstructor
public class ContabilidadUseCase {

    private final EgresoRepository egresoRepository;

    public Mono<Egreso> registrarEgreso(String descripcion, BigDecimal monto, String categoria) {
        if (descripcion == null || descripcion.isBlank()) {
            return Mono.error(DomainException.badRequest("La descripción del gasto/egreso es obligatoria"));
        }
        if (monto == null || monto.compareTo(BigDecimal.ZERO) <= 0) {
            return Mono.error(DomainException.badRequest("El monto del egreso debe ser mayor a cero"));
        }

        String categoriaNormalizada = normalizarCategoria(categoria);

        Egreso nuevo = Egreso.builder()
                .descripcion(descripcion.trim())
                .monto(monto.setScale(2, RoundingMode.HALF_UP))
                .categoria(categoriaNormalizada)
                .fecha(AppTime.now())
                .pagadoConCaja(false)
                .tipo("GASTO")
                .build();

        return egresoRepository.save(nuevo);
    }

    public Flux<Egreso> listarEgresos() {
        return egresoRepository.findAllOrderByFechaDesc();
    }

    public Mono<Void> eliminarEgreso(Long id) {
        if (id == null) {
            return Mono.error(DomainException.badRequest("El id del egreso es obligatorio"));
        }
        return egresoRepository.deleteById(id);
    }

    private String normalizarCategoria(String categoria) {
        if (categoria == null || categoria.isBlank()) {
            return CategoriaEgreso.COMPRA_INSUMOS.name();
        }
        return categoria.trim().toUpperCase().replace(" ", "_");
    }
}
