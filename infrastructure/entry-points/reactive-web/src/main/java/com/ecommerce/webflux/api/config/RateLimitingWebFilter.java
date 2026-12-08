package com.ecommerce.webflux.api.config;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 5)
public class RateLimitingWebFilter implements WebFilter {

    private static final long WINDOW_MS = 60_000L;
    private final Map<String, WindowCounter> counters = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().value();
        int limit = resolveLimitPerMinute(path, exchange.getRequest().getMethod().name());
        if (limit <= 0) {
            return chain.filter(exchange);
        }

        String clientIp = extractClientIp(exchange);
        String key = clientIp + ":" + bucketGroup(path);
        long now = System.currentTimeMillis();

        WindowCounter counter = counters.compute(key, (k, existing) -> {
            if (existing == null || (now - existing.windowStartMs) >= WINDOW_MS) {
                return new WindowCounter(now, new AtomicInteger(1));
            }
            existing.count.incrementAndGet();
            return existing;
        });

        if (counters.size() > 10_000) {
            counters.entrySet().removeIf(e -> (now - e.getValue().windowStartMs) >= WINDOW_MS);
        }

        if (counter.count.get() > limit) {
            var response = exchange.getResponse();
            response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
            byte[] body = "{\"code\":\"TOO_MANY_REQUESTS\",\"message\":\"Demasiadas solicitudes. Intente nuevamente en un minuto.\"}"
                    .getBytes(StandardCharsets.UTF_8);
            return response.writeWith(Mono.just(response.bufferFactory().wrap(body)));
        }

        return chain.filter(exchange);
    }

    private int resolveLimitPerMinute(String path, String method) {
        if (path.startsWith("/api/auth/")) {
            return 25;
        }
        if ("POST".equalsIgnoreCase(method) && "/api/ventas".equals(path)) {
            return 30;
        }
        if (path.startsWith("/api/webhooks/whatsapp")) {
            return 180;
        }
        return -1;
    }

    private String bucketGroup(String path) {
        if (path.startsWith("/api/auth/")) return "auth";
        if (path.startsWith("/api/webhooks/whatsapp")) return "whatsapp";
        return "ventas";
    }

    private String extractClientIp(ServerWebExchange exchange) {
        String cfIp = exchange.getRequest().getHeaders().getFirst("CF-Connecting-IP");
        if (cfIp != null && !cfIp.isBlank()) {
            return cfIp.trim();
        }
        String forwarded = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
        if (forwarded != null && !forwarded.isBlank()) {
            return forwarded.split(",")[0].trim();
        }
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        return remote != null && remote.getAddress() != null ? remote.getAddress().getHostAddress() : "unknown";
    }

    private record WindowCounter(long windowStartMs, AtomicInteger count) {
    }
}
