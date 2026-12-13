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

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationConsumerServiceTest {

    @Mock
    private NotificationMailService notificationMailService;

    @Mock
    private NotificationWebSocketHandler notificationWebSocketHandler;

    private NotificationConsumerService notificationConsumerService;

    @BeforeEach
    void setUp() {
        notificationConsumerService = new NotificationConsumerService(
                new NotificationDedupService(), notificationMailService, notificationWebSocketHandler);
    }

    @Test
    void consumeNotificationBroadcastsAndSendsMail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketHandler).broadcastNotification(request);
        verify(notificationMailService).send(request);
    }

    @Test
    void consumeNotificationProcessesDuplicateIdfOnce() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());

        notificationConsumerService.consumeNotification(request);
        notificationConsumerService.consumeNotification(request);

        verify(notificationMailService, times(1)).send(request);
        verify(notificationWebSocketHandler, times(1)).broadcastNotification(request);
    }

    @Test
    void consumeNotificationKeepsBroadcastWhenMailFails() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        when(notificationMailService.send(any())).thenReturn(false);

        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(request));

        verify(notificationWebSocketHandler).broadcastNotification(request);
    }

    @Test
    void consumeNotificationSkipsMailWithoutRecipientEmail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        request.setRecipientEmail(null);

        notificationConsumerService.consumeNotification(request);

        verify(notificationMailService, never()).send(any());
        verify(notificationWebSocketHandler).broadcastNotification(request);
    }

    @Test
    void consumeNotificationIgnoresNullPayload() {
        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(null));

        verify(notificationMailService, never()).send(any());
        verify(notificationWebSocketHandler, never()).broadcastNotification(any());
    }

    @Test
    void consumeNotificationReleasesDedupWhenUnexpectedExceptionEscapes() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        doThrow(new IllegalStateException("WS DOWN"))
                .doNothing()
                .when(notificationWebSocketHandler).broadcastNotification(any());

        assertThrows(IllegalStateException.class,
                () -> notificationConsumerService.consumeNotification(request));

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketHandler, times(2)).broadcastNotification(request);
        verify(notificationMailService, times(1)).send(request);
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
