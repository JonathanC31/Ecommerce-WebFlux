package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.usuario.gateways.ConfiguracionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

import java.util.Map;

@Repository
@RequiredArgsConstructor
public class ConfiguracionR2dbcAdapter implements ConfiguracionRepository {

    private final DatabaseClient databaseClient;

    @Override
    public Mono<String> obtenerValor(String clave, String valorPorDefecto) {
        return databaseClient.sql("SELECT valor FROM configuracion WHERE clave = :clave")
                .bind("clave", clave)
                .map((row, meta) -> row.get("valor", String.class))
                .one()
                .defaultIfEmpty(valorPorDefecto);
    }

    @Override
    public Mono<Map<String, String>> obtenerTodas() {
        return databaseClient.sql("SELECT clave, valor FROM configuracion")
                .map((row, meta) -> Map.entry(
                        row.get("clave", String.class),
                        row.get("valor", String.class)
                ))
                .all()
                .collectMap(Map.Entry::getKey, Map.Entry::getValue);
    }

    @Override
    public Mono<Void> guardarValor(String clave, String valor) {
        return databaseClient.sql("""
                        INSERT INTO configuracion (clave, valor, updated_at)
                        VALUES (:clave, :valor, :updatedAt)
                        ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor, updated_at = EXCLUDED.updated_at
                        """)
                .bind("clave", clave)
                .bind("valor", valor)
                .bind("updatedAt", AppTime.now())
                .fetch()
                .rowsUpdated()
                .then();
    }
}
