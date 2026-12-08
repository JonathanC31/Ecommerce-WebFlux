package com.ecommerce.webflux.events;

import com.ecommerce.webflux.events.handlers.CommandsHandler;
import com.ecommerce.webflux.events.handlers.EventsHandler;
import com.ecommerce.webflux.events.handlers.NotificationsHandler;
import com.ecommerce.webflux.events.handlers.QueriesHandler;
import com.ecommerce.webflux.usecase.agente.AgenteDomicilioUseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.reactivecommons.async.api.HandlerRegistry;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class HandlerRegistryConfigurationTest {

    private EventsHandler eventsHandler;
    private CommandsHandler commandsHandler;
    private QueriesHandler queriesHandler;
    private NotificationsHandler notificationHandler;

    @BeforeEach
    void setUp() {
        JsonMapper mapper = JsonMapper.builder().build();
        eventsHandler = new EventsHandler(Mockito.mock(AgenteDomicilioUseCase.class), mapper);
        commandsHandler = new CommandsHandler();
        queriesHandler = new QueriesHandler(mapper);
        notificationHandler = new NotificationsHandler();
    }

    @Test
    void testHandlerRegistry() {
        HandlerRegistryConfiguration config = new HandlerRegistryConfiguration();
        HandlerRegistry registry = config.handlerRegistry(
                commandsHandler, eventsHandler, queriesHandler, notificationHandler
        );
        assertNotNull(registry);
    }
}
