package com.laawe.purchasing.notification.service.kafka.consumer;

import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.notification.service.NotificationDedupService;
import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationConsumerServiceTest {

    @Mock
    private NotificationDedupService notificationDedupService;

    @Mock
    private NotificationMailService notificationMailService;

    @Mock
    private NotificationWebSocketHandler notificationWebSocketHandler;

    private NotificationConsumerService notificationConsumerService;

    @BeforeEach
    void setUp() {
        notificationConsumerService = new NotificationConsumerService(
                notificationDedupService, notificationMailService, notificationWebSocketHandler);
    }

    @Test
    void consumeNotificationBroadcastsAndSendsMail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true);

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketHandler).broadcastNotification(request);
        verify(notificationMailService).send(request);
    }

    @Test
    void consumeNotificationProcessesDuplicateIdfOnce() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true, false);

        notificationConsumerService.consumeNotification(request);
        notificationConsumerService.consumeNotification(request);

        verify(notificationMailService, times(1)).send(request);
        verify(notificationWebSocketHandler, times(1)).broadcastNotification(request);
    }

    @Test
    void consumeNotificationKeepsBroadcastWhenMailFails() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true);
        when(notificationMailService.send(any())).thenReturn(false);

        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(request));

        verify(notificationWebSocketHandler).broadcastNotification(request);
    }

    @Test
    void consumeNotificationSkipsMailWithoutRecipientEmail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        request.setRecipientEmail(null);
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true);

        notificationConsumerService.consumeNotification(request);

        verify(notificationMailService, never()).send(any());
        verify(notificationWebSocketHandler).broadcastNotification(request);
    }

    @Test
    void consumeNotificationIgnoresNullPayload() {
        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(null));

        verifyNoInteractions(notificationDedupService, notificationMailService, notificationWebSocketHandler);
    }

    @Test
    void consumeNotificationReleasesDedupWhenUnexpectedExceptionEscapes() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true, true);
        doThrow(new IllegalStateException("WS DOWN"))
                .doNothing()
                .when(notificationWebSocketHandler).broadcastNotification(any());

        assertThrows(IllegalStateException.class,
                () -> notificationConsumerService.consumeNotification(request));

        verify(notificationDedupService).unmark(request.getNotificationIdf());

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketHandler, times(2)).broadcastNotification(request);
        verify(notificationMailService, times(1)).send(request);
    }

    @Test
    void consumeNotificationPreservesOriginalErrorWhenUnmarkFails() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationDedupService.tryMarkProcessed(request.getNotificationIdf())).thenReturn(true);
        doThrow(new IllegalStateException("WS DOWN"))
                .when(notificationWebSocketHandler).broadcastNotification(any());
        doThrow(new RedisConnectionFailureException("redis down"))
                .when(notificationDedupService).unmark(request.getNotificationIdf());

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> notificationConsumerService.consumeNotification(request));

        assertEquals("WS DOWN", thrown.getMessage());
        verify(notificationDedupService).unmark(request.getNotificationIdf());
    }

    private NotificationRequest notificationRequest(UUID idf) {
        return NotificationRequest.builder()
                .notificationIdf(idf)
                .notificationType("PURCHASE_ORDER_APPROVED")
                .serviceName("PURCHASING-SERVICE")
                .recipientUsername("buyer")
                .recipientEmail("buyer@purchasing.local")
                .subject("Purchase order approved")
                .message("Your purchase order was approved")
                .build();
    }
}
