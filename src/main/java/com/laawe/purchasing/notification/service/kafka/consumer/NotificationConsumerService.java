package com.laawe.purchasing.notification.service.kafka.consumer;

import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.notification.service.NotificationDedupService;
import com.laawe.purchasing.notification.service.NotificationDedupService.Channel;
import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketBroadcaster;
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
    private final NotificationWebSocketBroadcaster notificationWebSocketBroadcaster;

    /**
     * Each channel is deduplicated separately and marked before its side effect, so a retry never
     * repeats a channel that already succeeded. Mail is the only channel that gets unmarked: a
     * failed send releases its mark and rethrows so Kafka retries the event (or dead-letters it),
     * while the WebSocket broadcast that already ran is not repeated. The WebSocket broadcast is
     * best effort (Redis fan-out errors fall back to local delivery) and never fails the event.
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

        if (notificationDedupService.tryMarkProcessed(notificationIdf, Channel.WS)) {
            notificationWebSocketBroadcaster.broadcastNotification(request);
        } else {
            log.debug("SKIPPING DUPLICATE WEBSOCKET DELIVERY FOR EVENT --- {}", notificationIdf);
        }

        if (!StringUtils.hasText(request.getRecipientEmail())) {
            return;
        }
        if (!notificationDedupService.tryMarkProcessed(notificationIdf, Channel.MAIL)) {
            log.debug("SKIPPING DUPLICATE MAIL DELIVERY FOR EVENT --- {}", notificationIdf);
            return;
        }
        try {
            notificationMailService.send(request);
        } catch (RuntimeException e) {
            unmarkMail(notificationIdf);
            log.error("FAILED TO DELIVER NOTIFICATION MAIL FOR EVENT --- {}. ERROR --- {}",
                    notificationIdf, e.getMessage());
            throw e;
        }
    }

    private void unmarkMail(UUID notificationIdf) {
        try {
            notificationDedupService.unmark(notificationIdf, Channel.MAIL);
        } catch (Exception cleanupException) {
            log.error("FAILED TO RELEASE MAIL DEDUP MARK FOR EVENT --- {}. ERROR --- {}",
                    notificationIdf, cleanupException.getMessage());
        }
    }
}
