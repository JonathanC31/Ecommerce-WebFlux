package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.contabilidad.Egreso;
import com.ecommerce.webflux.model.contabilidad.gateways.EgresoRepository;
import com.ecommerce.webflux.r2dbc.entity.EgresoData;
import com.ecommerce.webflux.r2dbc.repository.EgresoDataRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
@RequiredArgsConstructor
public class EgresoR2dbcAdapter implements EgresoRepository {

    private final EgresoDataRepository repository;

    @Override
    public Mono<Egreso> save(Egreso egreso) {
        EgresoData data = EgresoData.builder()
                .id(egreso.id())
                .descripcion(egreso.descripcion())
                .monto(egreso.monto())
                .fecha(egreso.fecha())
                .categoria(egreso.categoria())
                .referenciaId(egreso.referenciaId())
                .turnoCajaId(egreso.turnoCajaId())
                .pagadoConCaja(egreso.pagadoConCaja())
                .tipo(egreso.tipoEfectivo())
                .build();
        return repository.save(data).map(this::toDomain);
    }

    @Override
    public Flux<Egreso> findAllOrderByFechaDesc() {
        return repository.findAllByOrderByFechaDesc().map(this::toDomain);
    }

    @Override
    public Mono<Void> deleteById(Long id) {
        return repository.deleteById(id);
    }

    private Egreso toDomain(EgresoData d) {
        return Egreso.builder()
                .id(d.getId())
                .descripcion(d.getDescripcion())
                .monto(d.getMonto())
                .fecha(d.getFecha())
                .categoria(d.getCategoria())
                .referenciaId(d.getReferenciaId())
                .turnoCajaId(d.getTurnoCajaId())
                .pagadoConCaja(Boolean.TRUE.equals(d.getPagadoConCaja()))
                .tipo(d.getTipo() != null ? d.getTipo() : "GASTO")
                .build();
    }
}
