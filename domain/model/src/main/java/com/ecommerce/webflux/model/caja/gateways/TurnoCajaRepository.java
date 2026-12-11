package com.ecommerce.webflux.model.caja.gateways;

import com.ecommerce.webflux.model.caja.MovimientoCaja;
import com.ecommerce.webflux.model.caja.TurnoCaja;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface TurnoCajaRepository {
    Mono<TurnoCaja> findTurnoAbierto();
    Mono<TurnoCaja> findById(Long id);
    Flux<TurnoCaja> findUltimosTurnos(int limit);
    Mono<TurnoCaja> save(TurnoCaja turno);
    Mono<MovimientoCaja> registrarMovimiento(MovimientoCaja movimiento);
    Flux<MovimientoCaja> findMovimientosByTurno(Long turnoId);
}
