package com.laawe.purchasing.notification.service;

import com.laawe.purchasing.common.dto.NotificationRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationMailService {

    private final JavaMailSender mailSender;

    @Value("${notification.mail.enabled:true}")
    private boolean enabled;

    @Value("${notification.mail.from:no-reply@purchasing.local}")
    private String from;

    /**
     * Sends the notification mail. Returns {@code false} when the send failed or was skipped;
     * mail failures are never retried, so the caller only logs them.
     */
    public boolean send(NotificationRequest request) {
        if (!enabled) {
            log.debug("NOTIFICATION MAIL DISABLED, SKIPPING EVENT --- {}", request.getNotificationIdf());
            return false;
        }
        if (!StringUtils.hasText(request.getRecipientEmail())) {
            log.debug("NO RECIPIENT EMAIL FOR NOTIFICATION EVENT --- {}", request.getNotificationIdf());
            return false;
        }

        SimpleMailMessage mail = new SimpleMailMessage();
        mail.setFrom(from);
        mail.setTo(request.getRecipientEmail());
        mail.setSubject(request.getSubject());
        mail.setText(buildText(request));

        try {
            mailSender.send(mail);
        } catch (Exception e) {
            log.error("FAILED TO SEND NOTIFICATION MAIL FOR EVENT --- {}. ERROR --- {}",
                    request.getNotificationIdf(), e.getMessage());
            return false;
        }
        log.debug("NOTIFICATION MAIL SENT FOR EVENT --- {}", request.getNotificationIdf());
        return true;
    }

    private String buildText(NotificationRequest request) {
        String message = request.getMessage() != null ? request.getMessage() : "";
        return message + "\n\nService: " + request.getServiceName() + "\nType: " + request.getNotificationType();
    }
}
