package com.laawe.purchasing.notification.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.laawe.purchasing.common.dto.NotificationRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.net.URI;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class NotificationWebSocketBroadcasterTest {

    private static final String CHANNEL = "notification:ws:broadcast";
    private static final String INSTANCE_ID = "instance-a";
    private static final int MAX_MESSAGE_BYTES = 262144;

    private StringRedisTemplate redisTemplate;
    private NotificationWebSocketHandler webSocketHandler;
    private ObjectMapper objectMapper;
    private NotificationWebSocketBroadcaster broadcaster;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        webSocketHandler = mock(NotificationWebSocketHandler.class);
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        broadcaster = broadcaster(objectMapper, MAX_MESSAGE_BYTES);
    }

    @Test
    void broadcastPublishesEnvelopeAndDoesNotDeliverDirectly() throws Exception {
        NotificationRequest request = notificationRequest("buyer");
        when(redisTemplate.convertAndSend(eq(CHANNEL), anyString())).thenReturn(2L);

        broadcaster.broadcastNotification(request);

        ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
        verify(redisTemplate).convertAndSend(eq(CHANNEL), captor.capture());
        verify(webSocketHandler, never()).deliverToLocalSessions(any());

        NotificationWebSocketBroadcaster.Envelope envelope =
                objectMapper.readValue(captor.getValue(), NotificationWebSocketBroadcaster.Envelope.class);
        assertEquals(INSTANCE_ID, envelope.originInstanceId());
        assertEquals(request.getNotificationIdf(), envelope.payload().getNotificationIdf());
        assertEquals("buyer", envelope.payload().getRecipientUsername());
        assertEquals(request.getCreatedAt(), envelope.payload().getCreatedAt());
    }

    @Test
    void broadcastWithoutRecipientUsernamePublishesNothing() {
        broadcaster.broadcastNotification(notificationRequest(null));

        verifyNoInteractions(redisTemplate, webSocketHandler);
    }

    @Test
    void broadcastIgnoresNullRequest() {
        broadcaster.broadcastNotification(null);

        verifyNoInteractions(redisTemplate, webSocketHandler);
    }

    @Test
    void broadcastDeliversLocallyWhenRedisPublishFails() {
        NotificationRequest request = notificationRequest("buyer");
        when(redisTemplate.convertAndSend(eq(CHANNEL), anyString()))
                .thenThrow(new RedisConnectionFailureException("connection refused"));

        assertDoesNotThrow(() -> broadcaster.broadcastNotification(request));

        verify(webSocketHandler).deliverToLocalSessions(request);
    }

    @Test
    void broadcastDeliversLocallyWhenNoSubscriberReceivedTheMessage() {
        NotificationRequest request = notificationRequest("buyer");
        when(redisTemplate.convertAndSend(eq(CHANNEL), anyString())).thenReturn(0L);

        broadcaster.broadcastNotification(request);

        verify(webSocketHandler).deliverToLocalSessions(request);
    }

    @Test
    void broadcastDoesNotThrowWhenPayloadCannotBeSerialized() {
        NotificationWebSocketBroadcaster untypedMapperBroadcaster =
                broadcaster(new ObjectMapper(), MAX_MESSAGE_BYTES);

        assertDoesNotThrow(() -> untypedMapperBroadcaster.broadcastNotification(notificationRequest("buyer")));

        verifyNoInteractions(redisTemplate, webSocketHandler);
    }

    @Test
    void broadcastDropsMessagesAboveTheSizeLimit() {
        NotificationWebSocketBroadcaster smallLimitBroadcaster = broadcaster(objectMapper, 16);

        smallLimitBroadcaster.broadcastNotification(notificationRequest("buyer"));

        verifyNoInteractions(redisTemplate, webSocketHandler);
    }

    @Test
    void subscriberDeliversToLocalSessionsWhenThisInstanceIsTheOrigin() throws Exception {
        NotificationRequest request = notificationRequest("buyer");

        broadcaster.onBroadcastMessage(envelope(request, INSTANCE_ID));

        verify(webSocketHandler).deliverToLocalSessions(request);
    }

    @Test
    void subscriberDeliversToLocalSessionsWhenAnotherInstanceIsTheOrigin() throws Exception {
        NotificationRequest request = notificationRequest("buyer");

        broadcaster.onBroadcastMessage(envelope(request, "instance-b"));

        verify(webSocketHandler).deliverToLocalSessions(request);
    }

    @Test
    void subscriberIgnoresInvalidJson() {
        assertDoesNotThrow(() -> broadcaster.onBroadcastMessage("{not-json"));

        verifyNoInteractions(webSocketHandler);
    }

    @Test
    void subscriberIgnoresBlankMessage() {
        assertDoesNotThrow(() -> broadcaster.onBroadcastMessage("   "));

        verifyNoInteractions(webSocketHandler);
    }

    @Test
    void subscriberIgnoresOversizedMessage() {
        NotificationWebSocketBroadcaster smallLimitBroadcaster = broadcaster(objectMapper, 16);

        assertDoesNotThrow(() -> smallLimitBroadcaster.onBroadcastMessage(
                "{\"originInstanceId\":\"instance-b\",\"payload\":{}}"));

        verifyNoInteractions(webSocketHandler);
    }

    @Test
    void subscriberIgnoresEnvelopeWithoutPayload() {
        assertDoesNotThrow(() -> broadcaster.onBroadcastMessage(
                "{\"originInstanceId\":\"instance-b\",\"payload\":null}"));

        verifyNoInteractions(webSocketHandler);
    }

    @Test
    void subscriberIgnoresEnvelopeWithoutOrigin() throws Exception {
        String json = objectMapper.writeValueAsString(
                new NotificationWebSocketBroadcaster.Envelope(null, notificationRequest("buyer")));

        assertDoesNotThrow(() -> broadcaster.onBroadcastMessage(json));

        verifyNoInteractions(webSocketHandler);
    }

    @Test
    void subscriberSendsOnlyToMatchingLocalSessions() throws Exception {
        NotificationWebSocketHandler localHandler = new NotificationWebSocketHandler(objectMapper);
        WebSocketSession buyerSession = session("s-buyer", "buyer");
        WebSocketSession vendorSession = session("s-vendor", "vendor");
        localHandler.afterConnectionEstablished(buyerSession);
        localHandler.afterConnectionEstablished(vendorSession);
        NotificationWebSocketBroadcaster localBroadcaster = new NotificationWebSocketBroadcaster(
                redisTemplate, localHandler, objectMapper, CHANNEL, INSTANCE_ID, MAX_MESSAGE_BYTES);

        localBroadcaster.onBroadcastMessage(envelope(notificationRequest("buyer"), "instance-b"));

        verify(buyerSession).sendMessage(any());
        verify(vendorSession, never()).sendMessage(any());
    }

    private NotificationWebSocketBroadcaster broadcaster(ObjectMapper mapper, int maxMessageBytes) {
        return new NotificationWebSocketBroadcaster(
                redisTemplate, webSocketHandler, mapper, CHANNEL, INSTANCE_ID, maxMessageBytes);
    }

    private String envelope(NotificationRequest request, String originInstanceId) throws Exception {
        return objectMapper.writeValueAsString(
                new NotificationWebSocketBroadcaster.Envelope(originInstanceId, request));
    }

    private WebSocketSession session(String id, String username) throws IOException {
        WebSocketSession session = mock(WebSocketSession.class);
        Map<String, Object> attributes = new HashMap<>();
        attributes.put(NotificationWebSocketHandler.USERNAME_ATTRIBUTE, username);
        when(session.getId()).thenReturn(id);
        when(session.getUri()).thenReturn(URI.create("ws://localhost/ws/notifications"));
        when(session.getAttributes()).thenReturn(attributes);
        when(session.isOpen()).thenReturn(true);
        return session;
    }

    private NotificationRequest notificationRequest(String recipientUsername) {
        return NotificationRequest.builder()
                .notificationIdf(UUID.randomUUID())
                .notificationType("PURCHASE_ORDER_APPROVED")
                .serviceName("PURCHASING-SERVICE")
                .recipientUsername(recipientUsername)
                .subject("Purchase order approved")
                .message("Your purchase order was approved")
                .createdAt(LocalDateTime.of(2026, 12, 23, 10, 15, 30))
                .build();
    }
}
