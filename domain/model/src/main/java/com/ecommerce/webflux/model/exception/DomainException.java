package com.ecommerce.webflux.model.exception;

import lombok.Getter;

@Getter
public class DomainException extends RuntimeException {
    private final String code;
    private final int status;

    public DomainException(String code, String message, int status) {
        super(message);
        this.code = code;
        this.status = status;
    }

    public static DomainException badRequest(String message) {
        return new DomainException("BAD_REQUEST", message, 400);
    }

    public static DomainException unauthorized(String message) {
        return new DomainException("UNAUTHORIZED", message, 401);
    }

    public static DomainException forbidden(String message) {
        return new DomainException("FORBIDDEN", message, 403);
    }

    public static DomainException notFound(String message) {
        return new DomainException("NOT_FOUND", message, 404);
    }

    public static DomainException conflict(String message) {
        return new DomainException("CONFLICT", message, 409);
    }
}
