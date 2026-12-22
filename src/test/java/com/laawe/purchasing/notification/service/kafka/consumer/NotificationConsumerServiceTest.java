package com.laawe.purchasing.notification.service.kafka.consumer;

import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.notification.service.NotificationDedupService;
import com.laawe.purchasing.notification.service.NotificationDedupService.Channel;
import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketBroadcaster;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.mail.MailSendException;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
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
    private NotificationWebSocketBroadcaster notificationWebSocketBroadcaster;

    private NotificationConsumerService notificationConsumerService;

    @BeforeEach
    void setUp() {
        notificationConsumerService = new NotificationConsumerService(
                notificationDedupService, notificationMailService, notificationWebSocketBroadcaster);
    }

    @Test
    void consumeNotificationMarksEachChannelBeforeItsDelivery() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true);
        when(notificationDedupService.tryMarkProcessed(idf, Channel.MAIL)).thenReturn(true);

        notificationConsumerService.consumeNotification(request);

        InOrder inOrder = inOrder(notificationDedupService,
                notificationWebSocketBroadcaster, notificationMailService);
        inOrder.verify(notificationDedupService).tryMarkProcessed(idf, Channel.WS);
        inOrder.verify(notificationWebSocketBroadcaster).broadcastNotification(request);
        inOrder.verify(notificationDedupService).tryMarkProcessed(idf, Channel.MAIL);
        inOrder.verify(notificationMailService).send(request);
    }

    @Test
    void consumeNotificationSkipsBothChannelsForDuplicate() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(false);
        when(notificationDedupService.tryMarkProcessed(idf, Channel.MAIL)).thenReturn(false);

        notificationConsumerService.consumeNotification(request);

        verifyNoInteractions(notificationWebSocketBroadcaster, notificationMailService);
        verify(notificationDedupService, never()).unmark(any(), any());
    }

    @Test
    void retryAfterMailFailureResendsMailWithoutRepeatingWebSocket() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true, false);
        when(notificationDedupService.tryMarkProcessed(idf, Channel.MAIL)).thenReturn(true, true);
        when(notificationMailService.send(request))
                .thenThrow(new MailSendException("SMTP DOWN"))
                .thenReturn(true);

        assertThrows(MailSendException.class,
                () -> notificationConsumerService.consumeNotification(request));
        verify(notificationDedupService).unmark(idf, Channel.MAIL);

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketBroadcaster, times(1)).broadcastNotification(request);
        verify(notificationMailService, times(2)).send(request);
    }

    @Test
    void skippedMailDoesNotFailTheEventOrReleaseItsMark() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true);
        when(notificationDedupService.tryMarkProcessed(idf, Channel.MAIL)).thenReturn(true);
        when(notificationMailService.send(request)).thenReturn(false);

        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(request));

        verify(notificationDedupService, never()).unmark(any(), any());
    }

    @Test
    void consumeNotificationSkipsMailWithoutRecipientEmail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        request.setRecipientEmail(null);
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true);

        notificationConsumerService.consumeNotification(request);

        verify(notificationWebSocketBroadcaster).broadcastNotification(request);
        verify(notificationDedupService, never()).tryMarkProcessed(idf, Channel.MAIL);
        verifyNoInteractions(notificationMailService);
    }

    @Test
    void webSocketFailureKeepsItsMarkAndSkipsMail() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true);
        doThrow(new IllegalStateException("WS DOWN"))
                .when(notificationWebSocketBroadcaster).broadcastNotification(request);

        assertThrows(IllegalStateException.class,
                () -> notificationConsumerService.consumeNotification(request));

        verify(notificationDedupService, never()).unmark(any(), any());
        verifyNoInteractions(notificationMailService);
    }

    @Test
    void mailErrorIsKeptWhenUnmarkFails() {
        NotificationRequest request = notificationRequest(UUID.randomUUID());
        UUID idf = request.getNotificationIdf();
        when(notificationDedupService.tryMarkProcessed(idf, Channel.WS)).thenReturn(true);
        when(notificationDedupService.tryMarkProcessed(idf, Channel.MAIL)).thenReturn(true);
        doThrow(new MailSendException("SMTP DOWN"))
                .when(notificationMailService).send(request);
        doThrow(new RedisConnectionFailureException("redis down"))
                .when(notificationDedupService).unmark(idf, Channel.MAIL);

        MailSendException thrown = assertThrows(MailSendException.class,
                () -> notificationConsumerService.consumeNotification(request));

        assertEquals("SMTP DOWN", thrown.getMessage());
        verify(notificationDedupService).unmark(idf, Channel.MAIL);
    }

    @Test
    void consumeNotificationIgnoresNullPayload() {
        assertDoesNotThrow(() -> notificationConsumerService.consumeNotification(null));

        verifyNoInteractions(notificationDedupService, notificationMailService,
                notificationWebSocketBroadcaster);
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
