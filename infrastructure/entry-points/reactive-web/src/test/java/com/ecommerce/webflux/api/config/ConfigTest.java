package com.ecommerce.webflux.api.config;

import com.ecommerce.webflux.api.Handler;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.List;

import static org.springframework.web.reactive.function.server.RequestPredicates.GET;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

class ConfigTest {

    @Test
    void securityHeadersShouldBeApplied() {
        Handler handler = new Handler();
        CorsConfig corsConfig = new CorsConfig();
        var corsSource = corsConfig.corsConfigurationSource(List.of("http://localhost:4200"));

        WebTestClient client = WebTestClient.bindToRouterFunction(route(GET("/api/health"), handler::listenGETUseCase))
                .webFilter(corsConfig.corsWebFilter(corsSource), new SecurityHeadersConfig())
                .build();

        client.get()
                .uri("/api/health")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("Content-Security-Policy",
                        "default-src 'self'; frame-ancestors 'self'; form-action 'self'")
                .expectHeader().valueEquals("Strict-Transport-Security", "max-age=31536000; includeSubDomains; preload")
                .expectHeader().valueEquals("X-Content-Type-Options", "nosniff")
                .expectHeader().valueEquals("Cache-Control", "no-store")
                .expectHeader().valueEquals("Pragma", "no-cache")
                .expectHeader().valueEquals("Referrer-Policy", "strict-origin-when-cross-origin");
    }
}
