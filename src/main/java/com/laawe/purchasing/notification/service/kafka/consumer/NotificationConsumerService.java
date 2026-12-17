package com.laawe.purchasing.notification.service.kafka.consumer;

import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.notification.service.NotificationDedupService;
import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationConsumerService {

    private final NotificationDedupService notificationDedupService;
    private final NotificationMailService notificationMailService;
    private final NotificationWebSocketHandler notificationWebSocketHandler;

    /**
     * Broadcast runs first (in-memory, cheap) and mail last, with dedup marked before both and
     * released only when an unexpected exception escapes, so a retry re-runs both. Mail can no
     * longer duplicate on retry because nothing after it can throw; a lost mail is accepted.
     */
    @KafkaListener(
            topics = "${notification-topic.consume-topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "notificationKafkaListenerContainerFactory"
    )
    public void consumeNotification(NotificationRequest request) {
        if (request == null) {
            return;
        }
        log.info("RECEIVING NOTIFICATION EVENT --- [{}] FROM SERVICE --- [{}]",
                request.getNotificationType(), request.getServiceName());

        UUID notificationIdf = request.getNotificationIdf();
        if (!notificationDedupService.tryMarkProcessed(notificationIdf)) {
            log.debug("SKIPPING DUPLICATE NOTIFICATION EVENT --- {}", notificationIdf);
            return;
        }

        try {
            notificationWebSocketHandler.broadcastNotification(request);
            if (StringUtils.hasText(request.getRecipientEmail())
                    && !notificationMailService.send(request)) {
                log.warn("FAILED TO DELIVER NOTIFICATION MAIL FOR EVENT --- {}", notificationIdf);
            }
        } catch (Exception e) {
            try {
                notificationDedupService.unmark(notificationIdf);
            } catch (Exception cleanupException) {
                log.error("FAILED TO RELEASE DEDUP MARK FOR EVENT --- {}. ERROR --- {}",
                        notificationIdf, cleanupException.getMessage());
            }
            log.error("FAILED TO PROCESS NOTIFICATION EVENT --- {}. ERROR --- {}", notificationIdf, e.getMessage());
            throw e;
        }
    }
}
