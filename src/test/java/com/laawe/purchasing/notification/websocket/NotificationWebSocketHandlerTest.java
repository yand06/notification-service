package com.laawe.purchasing.notification.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.laawe.purchasing.common.dto.NotificationRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NotificationWebSocketHandlerTest {

    private NotificationWebSocketHandler notificationWebSocketHandler;

    @BeforeEach
    void setUp() {
        notificationWebSocketHandler = new NotificationWebSocketHandler(new ObjectMapper());
    }

    @Test
    void broadcastSendsOnlyToRecipientSessions() throws Exception {
        WebSocketSession buyerSession = session("s-buyer", URI.create("ws://localhost/ws/notifications?username=buyer"));
        WebSocketSession vendorSession = session("s-vendor", URI.create("ws://localhost/ws/notifications?username=vendor"));
        notificationWebSocketHandler.afterConnectionEstablished(buyerSession);
        notificationWebSocketHandler.afterConnectionEstablished(vendorSession);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        ArgumentCaptor<TextMessage> captor = ArgumentCaptor.forClass(TextMessage.class);
        verify(buyerSession).sendMessage(captor.capture());
        verify(vendorSession, never()).sendMessage(any());
        assertTrue(captor.getValue().getPayload().contains("\"notificationType\":\"PURCHASE_ORDER_APPROVED\""));
    }

    @Test
    void broadcastPrefersHandshakeAttributeUsername() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications"));
        when(session.getAttributes()).thenReturn(new HashMap<>(Map.of(NotificationWebSocketHandler.USERNAME_ATTRIBUTE, "buyer")));
        notificationWebSocketHandler.afterConnectionEstablished(session);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        verify(session).sendMessage(any(TextMessage.class));
    }

    @Test
    void broadcastSendsNothingWithoutRegisteredSessions() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications?username=buyer"));
        notificationWebSocketHandler.afterConnectionEstablished(session);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("other-user"));

        verify(session, never()).sendMessage(any());
    }

    @Test
    void connectionWithoutUsernameIsClosed() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications"));
        notificationWebSocketHandler.afterConnectionEstablished(session);

        verify(session).close(CloseStatus.POLICY_VIOLATION);
    }

    @Test
    void broadcastRemovesClosedSessions() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications?username=buyer"));
        when(session.isOpen()).thenReturn(false);
        notificationWebSocketHandler.afterConnectionEstablished(session);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));
        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        verify(session, never()).sendMessage(any());
        verify(session, times(1)).isOpen();
    }

    @Test
    void broadcastRemovesFailingSessions() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications?username=buyer"));
        doThrow(new IOException("BROKEN PIPE")).when(session).sendMessage(any());
        notificationWebSocketHandler.afterConnectionEstablished(session);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));
        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        verify(session, times(1)).sendMessage(any());
    }

    @Test
    void afterConnectionClosedRemovesSession() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications?username=buyer"));
        notificationWebSocketHandler.afterConnectionEstablished(session);
        notificationWebSocketHandler.afterConnectionClosed(session, CloseStatus.NORMAL);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        verify(session, never()).sendMessage(any());
    }

    @Test
    void afterConnectionClosedRemovesDecoratedSession() throws Exception {
        WebSocketSession session = session("s1", URI.create("ws://localhost/ws/notifications?username=buyer"));
        notificationWebSocketHandler.afterConnectionEstablished(session);
        notificationWebSocketHandler.afterConnectionClosed(session, CloseStatus.NORMAL);
        notificationWebSocketHandler.afterConnectionClosed(session, CloseStatus.NORMAL);

        notificationWebSocketHandler.broadcastNotification(notificationRequest("buyer"));

        verify(session, never()).sendMessage(any());
    }

    private WebSocketSession session(String id, URI uri) throws IOException {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn(id);
        when(session.getUri()).thenReturn(uri);
        when(session.getAttributes()).thenReturn(new HashMap<>());
        when(session.isOpen()).thenReturn(true);
        return session;
    }

    private NotificationRequest notificationRequest(String recipientUsername) {
        return NotificationRequest.builder()
                .notificationIdf(UUID.randomUUID())
                .notificationType("PURCHASE_ORDER_APPROVED")
                .serviceName("PURCHASING-SERVICE")
                .recipientUsername(recipientUsername)
                .build();
    }
}
