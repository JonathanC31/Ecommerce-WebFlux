package com.ecommerce.webflux.api.security;

import com.ecommerce.webflux.usecase.auth.AuthUseCase;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.core.user.OAuth2User;
import org.springframework.security.web.server.WebFilterExchange;
import org.springframework.security.web.server.authentication.ServerAuthenticationSuccessHandler;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;

import java.net.URI;

@Component
public class ReactiveOAuth2SuccessHandler implements ServerAuthenticationSuccessHandler {

    private final AuthUseCase authUseCase;
    private final String frontendLoginRedirectUrl;

    public ReactiveOAuth2SuccessHandler(
            AuthUseCase authUseCase,
            @Value("${app.security.oauth2.frontend-redirect-url:http://localhost:4200/login}") String frontendLoginRedirectUrl
    ) {
        this.authUseCase = authUseCase;
        this.frontendLoginRedirectUrl = frontendLoginRedirectUrl;
    }

    @Override
    public Mono<Void> onAuthenticationSuccess(WebFilterExchange webFilterExchange, Authentication authentication) {
        if (!(authentication.getPrincipal() instanceof OAuth2User oAuth2User)) {
            return redirectTo(webFilterExchange, UriComponentsBuilder.fromUriString(frontendLoginRedirectUrl)
                    .queryParam("error", "oauth2_invalid_principal")
                    .build().toUri());
        }

        String email = oAuth2User.getAttribute("email");
        String name = oAuth2User.getAttribute("name");

        if (email == null || email.isBlank()) {
            return redirectTo(webFilterExchange, UriComponentsBuilder.fromUriString(frontendLoginRedirectUrl)
                    .queryParam("error", "email_not_found")
                    .build().toUri());
        }

        return authUseCase.loginOrRegisterOAuth2(email, name)
                .flatMap(authToken -> redirectTo(
                        webFilterExchange,
                        UriComponentsBuilder.fromUriString(frontendLoginRedirectUrl)
                                .queryParam("token", authToken.token())
                                .build().toUri()
                ));
    }

    private Mono<Void> redirectTo(WebFilterExchange exchange, URI location) {
        var response = exchange.getExchange().getResponse();
        response.setStatusCode(HttpStatus.FOUND);
        response.getHeaders().setLocation(location);
        return response.setComplete();
    }
}
