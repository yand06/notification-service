package com.laawe.purchasing.notification.service;

import com.laawe.purchasing.common.dto.NotificationRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class NotificationMailServiceTest {

    @Mock
    private JavaMailSender javaMailSender;

    @InjectMocks
    private NotificationMailService notificationMailService;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(notificationMailService, "from", "no-reply@purchasing.local");
    }

    @Test
    void sendBuildsMailMessage() {
        ReflectionTestUtils.setField(notificationMailService, "enabled", true);

        assertTrue(notificationMailService.send(notificationRequest()));

        ArgumentCaptor<SimpleMailMessage> captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(javaMailSender).send(captor.capture());

        SimpleMailMessage mail = captor.getValue();
        assertEquals("no-reply@purchasing.local", mail.getFrom());
        assertArrayEquals(new String[]{"buyer@purchasing.local"}, mail.getTo());
        assertEquals("Purchase order approved", mail.getSubject());
        assertEquals("Your purchase order was approved\n\nService: PURCHASING-SERVICE\nType: PURCHASE_ORDER_APPROVED",
                mail.getText());
    }

    @Test
    void sendSkipsWhenMailDisabled() {
        ReflectionTestUtils.setField(notificationMailService, "enabled", false);

        assertFalse(notificationMailService.send(notificationRequest()));

        verifyNoInteractions(javaMailSender);
    }

    @Test
    void sendThrowsWhenMailFails() {
        ReflectionTestUtils.setField(notificationMailService, "enabled", true);
        doThrow(new MailSendException("SMTP DOWN")).when(javaMailSender).send(any(SimpleMailMessage.class));

        assertThrows(MailSendException.class, () -> notificationMailService.send(notificationRequest()));
    }

    @Test
    void sendSkipsWithoutRecipientEmail() {
        ReflectionTestUtils.setField(notificationMailService, "enabled", true);
        NotificationRequest request = notificationRequest();
        request.setRecipientEmail(null);

        assertFalse(notificationMailService.send(request));

        verifyNoInteractions(javaMailSender);
    }

    private NotificationRequest notificationRequest() {
        return NotificationRequest.builder()
                .notificationIdf(UUID.randomUUID())
                .notificationType("PURCHASE_ORDER_APPROVED")
                .serviceName("PURCHASING-SERVICE")
                .recipientEmail("buyer@purchasing.local")
                .subject("Purchase order approved")
                .message("Your purchase order was approved")
                .build();
    }
}
