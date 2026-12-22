package com.laawe.purchasing.notification.websocket;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.laawe.purchasing.common.dto.NotificationRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Fans a notification out to the WebSocket sessions of every notification-service instance
 * through Redis pub/sub.
 *
 * <p>The instance that consumes the Kafka event only publishes an {@link Envelope} (origin
 * instance id plus the payload). Every instance subscribed to the channel, the origin included,
 * delivers the payload to its own local sessions. There is a single delivery path, so a
 * successful publish is never delivered twice. Redis pub/sub is fire-and-forget: a message
 * published while an instance is down is lost, so WebSocket stays at-most-once.
 *
 * <p>Redis is best effort for WebSocket: a publish error is logged and the origin instance
 * delivers to its local sessions instead, so the Kafka event is never failed because of the
 * WebSocket fan-out. Mail and deduplication keep their own (strict) Redis semantics.</p>
 */
@Service
@Slf4j
public class NotificationWebSocketBroadcaster {

    private final StringRedisTemplate redisTemplate;
    private final NotificationWebSocketHandler webSocketHandler;
    private final ObjectMapper objectMapper;
    private final String channel;
    private final String instanceId;
    private final int maxMessageBytes;

    public NotificationWebSocketBroadcaster(
            StringRedisTemplate redisTemplate,
            NotificationWebSocketHandler webSocketHandler,
            ObjectMapper objectMapper,
            @Value("${notification.websocket.broadcast-channel:notification:ws:broadcast}") String channel,
            @Value("${notification.websocket.instance-id:}") String instanceId,
            @Value("${notification.websocket.max-message-bytes:262144}") int maxMessageBytes) {
        if (!StringUtils.hasText(channel)) {
            throw new IllegalArgumentException("notification.websocket.broadcast-channel must not be blank");
        }
        if (maxMessageBytes <= 0) {
            throw new IllegalArgumentException("notification.websocket.max-message-bytes must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.webSocketHandler = webSocketHandler;
        this.objectMapper = objectMapper;
        this.channel = channel;
        this.instanceId = StringUtils.hasText(instanceId) ? instanceId : UUID.randomUUID().toString();
        this.maxMessageBytes = maxMessageBytes;
    }

    /**
     * Publishes the notification for every instance to deliver. Never throws for Redis or
     * serialization problems: on a publish failure the origin delivers locally instead.
     */
    public void broadcastNotification(NotificationRequest request) {
        if (request == null) {
            return;
        }
        if (!StringUtils.hasText(request.getRecipientUsername())) {
            log.debug("NO RECIPIENT USERNAME FOR NOTIFICATION EVENT --- {}", request.getNotificationIdf());
            return;
        }
        String json;
        try {
            json = objectMapper.writeValueAsString(new Envelope(instanceId, request));
        } catch (JsonProcessingException e) {
            log.error("FAILED TO SERIALIZE WEBSOCKET BROADCAST FOR EVENT --- {}. ERROR --- {}",
                    request.getNotificationIdf(), e.getMessage());
            return;
        }
        int messageBytes = json.getBytes(StandardCharsets.UTF_8).length;
        if (messageBytes > maxMessageBytes) {
            log.error("WEBSOCKET BROADCAST TOO LARGE FOR EVENT --- {} ({} > {} bytes)",
                    request.getNotificationIdf(), messageBytes, maxMessageBytes);
            return;
        }
        try {
            Long receivers = redisTemplate.convertAndSend(channel, json);
            if (receivers != null && receivers == 0) {
                log.warn("NO WEBSOCKET BROADCAST SUBSCRIBER FOR EVENT --- {}. DELIVERING LOCALLY.",
                        request.getNotificationIdf());
                webSocketHandler.deliverToLocalSessions(request);
            }
        } catch (DataAccessException e) {
            log.error("FAILED TO PUBLISH WEBSOCKET BROADCAST FOR EVENT --- {}. "
                            + "DELIVERING LOCALLY. ERROR --- {}",
                    request.getNotificationIdf(), e.getMessage());
            webSocketHandler.deliverToLocalSessions(request);
        }
    }

    /**
     * Handles one Redis message. Malformed, oversized or incomplete messages are logged and
     * dropped; they must never break the subscription thread. The origin instance is not
     * special-cased: it delivers like any other subscriber.
     */
    public void onBroadcastMessage(String json) {
        if (!StringUtils.hasText(json)) {
            log.warn("IGNORING EMPTY WEBSOCKET BROADCAST MESSAGE");
            return;
        }
        int messageBytes = json.getBytes(StandardCharsets.UTF_8).length;
        if (messageBytes > maxMessageBytes) {
            log.warn("IGNORING OVERSIZED WEBSOCKET BROADCAST MESSAGE ({} > {} bytes)",
                    messageBytes, maxMessageBytes);
            return;
        }
        Envelope envelope;
        try {
            envelope = objectMapper.readValue(json, Envelope.class);
        } catch (JsonProcessingException e) {
            log.warn("IGNORING INVALID WEBSOCKET BROADCAST MESSAGE. ERROR --- {}", e.getMessage());
            return;
        }
        if (envelope == null
                || !StringUtils.hasText(envelope.originInstanceId())
                || envelope.payload() == null) {
            log.warn("IGNORING INCOMPLETE WEBSOCKET BROADCAST MESSAGE");
            return;
        }
        log.debug("DELIVERING WEBSOCKET BROADCAST FROM INSTANCE --- {} ON INSTANCE --- {}",
                envelope.originInstanceId(), instanceId);
        webSocketHandler.deliverToLocalSessions(envelope.payload());
    }

    public String getInstanceId() {
        return instanceId;
    }

    public String getChannel() {
        return channel;
    }

    public record Envelope(
            @JsonProperty("originInstanceId") String originInstanceId,
            @JsonProperty("payload") NotificationRequest payload) {
    }
}
