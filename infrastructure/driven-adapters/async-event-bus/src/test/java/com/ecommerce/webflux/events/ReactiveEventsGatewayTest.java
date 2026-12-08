package com.ecommerce.webflux.events;

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.reactivecommons.api.domain.DomainEventBus;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ReactiveEventsGatewayTest {

    @Mock
    private DomainEventBus domainEventBus;

    @Mock
    private JsonMapper objectMapper;

    private ReactiveEventsGateway gateway;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        gateway = new ReactiveEventsGateway(domainEventBus, objectMapper);
        when(domainEventBus.emit(any(CloudEvent.class))).thenReturn(Mono.empty());
    }

    @Test
    void testEmitConstructsCloudEvent() {
        Object event = "testEvent";
        when(objectMapper.valueToTree(event)).thenReturn(mock(ObjectNode.class));

        gateway.emit("ecommerce.pedido.actualizado", event).block();

        ArgumentCaptor<CloudEvent> eventCaptor = ArgumentCaptor.forClass(CloudEvent.class);
        verify(domainEventBus, times(1)).emit(eventCaptor.capture());

        CloudEvent cloudEvent = eventCaptor.getValue();
        assertEquals("ecommerce.pedido.actualizado", cloudEvent.getType());
        assertEquals("urn:ecommerce:webflux", cloudEvent.getSource().toString());
    }

    @Test
    void testNotifyConstructsCloudEvent() {
        Object event = "testNotificationEvent";
        when(objectMapper.valueToTree(event)).thenReturn(mock(ObjectNode.class));

        gateway.notify(event).block();

        ArgumentCaptor<CloudEvent> eventCaptor = ArgumentCaptor.forClass(CloudEvent.class);
        verify(domainEventBus, times(1)).emit(eventCaptor.capture());

        CloudEvent cloudEvent = eventCaptor.getValue();
        assertEquals(ReactiveEventsGateway.SOME_NOTIFICATION_NAME, cloudEvent.getType());
        assertEquals("urn:ecommerce:webflux", cloudEvent.getSource().toString());
    }
}
