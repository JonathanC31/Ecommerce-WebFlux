package com.ecommerce.webflux.model.common;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;

public final class AppTime {

    public static final ZoneId COLOMBIA_ZONE = ZoneId.of("America/Bogota");

    private AppTime() {
    }

    public static LocalDateTime now() {
        return LocalDateTime.now(COLOMBIA_ZONE);
    }

    public static LocalDate today() {
        return LocalDate.now(COLOMBIA_ZONE);
    }

    public static LocalTime currentTime() {
        return LocalTime.now(COLOMBIA_ZONE);
    }
}
