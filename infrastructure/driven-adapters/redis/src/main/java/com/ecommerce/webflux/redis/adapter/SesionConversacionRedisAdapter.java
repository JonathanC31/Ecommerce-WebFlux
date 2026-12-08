package com.ecommerce.webflux.redis.adapter;

import com.ecommerce.webflux.model.agente.MensajeHistorial;
import com.ecommerce.webflux.model.agente.gateways.SesionConversacionGateway;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Component
@RequiredArgsConstructor
public class SesionConversacionRedisAdapter implements SesionConversacionGateway {

    private static final String KEY_PREFIX = "ecommerce:whatsapp:sesion:";
    private static final Duration SESION_TTL = Duration.ofHours(2);
    private static final int MAX_MENSAJES = 12;

    private final ReactiveStringRedisTemplate redisTemplate;
    private final JsonMapper jsonMapper;

    @Override
    public Mono<List<MensajeHistorial>> obtenerHistorial(String telefono) {
        return redisTemplate.opsForValue().get(KEY_PREFIX + telefono)
                .map(json -> (List<MensajeHistorial>) jsonMapper.readValue(
                        json, new TypeReference<List<MensajeHistorial>>() {}))
                .defaultIfEmpty(List.of())
                .onErrorReturn(List.of());
    }

    @Override
    public Mono<Void> guardarInteraccion(String telefono, String mensajeUsuario, String respuestaAgente) {
        return obtenerHistorial(telefono)
                .flatMap(actual -> {
                    List<MensajeHistorial> nuevo = new ArrayList<>(actual);
                    nuevo.add(new MensajeHistorial("user", mensajeUsuario));
                    nuevo.add(new MensajeHistorial("model", respuestaAgente));
                    if (nuevo.size() > MAX_MENSAJES) {
                        nuevo = nuevo.subList(nuevo.size() - MAX_MENSAJES, nuevo.size());
                    }
                    String json = jsonMapper.writeValueAsString(nuevo);
                    return redisTemplate.opsForValue().set(KEY_PREFIX + telefono, json, SESION_TTL);
                })
                .then()
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<Void> limpiarSesion(String telefono) {
        return redisTemplate.delete(KEY_PREFIX + telefono)
                .then()
                .onErrorResume(err -> Mono.empty());
    }
}
