package com.ecommerce.webflux.events;

import com.ecommerce.webflux.events.handlers.CommandsHandler;
import com.ecommerce.webflux.events.handlers.EventsHandler;
import com.ecommerce.webflux.events.handlers.NotificationsHandler;
import com.ecommerce.webflux.events.handlers.QueriesHandler;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import org.reactivecommons.async.api.HandlerRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class HandlerRegistryConfiguration {

    @Bean
    public HandlerRegistry handlerRegistry(
            CommandsHandler commands,
            EventsHandler events,
            QueriesHandler queries,
            NotificationsHandler notification
    ) {
        return HandlerRegistry.register()
                .listenCloudEvent(EventsGateway.EVENT_WHATSAPP_MENSAJE_ENTRANTE, events::handleWhatsAppMensaje)
                .listenCloudEvent(EventsGateway.EVENT_PEDIDO_ACTUALIZADO, events::handlePedidoActualizado)
                .listenNotificationCloudEvent("some.broadcast.event.name", notification::handleNotificationA)
                .handleCloudEventCommand("some.command.name", commands::handleCommandA)
                .serveCloudEventQuery("some.query.name", queries::handleQueryA);
    }
}
