package com.ecommerce.webflux.model.events;

import java.time.LocalDateTime;

public record WhatsAppMensajeEvento(
        String messageId,
        String fromPhone,
        String profileName,
        String textBody,
        LocalDateTime receivedAt
) {
}
