package com.laawe.purchasing.notification.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

/**
 * Tracks processed notification ids per delivery channel in Redis with a TTL, so duplicate Kafka
 * deliveries are skipped across restarts and instances. Marking uses atomic SET NX with expiry; a
 * Redis failure propagates to the caller so the event is retried or dead-lettered, never delivered
 * without deduplication. If releasing a mark fails after a processing error, that channel may be
 * skipped until the TTL expires.
 */
@Service
public class NotificationDedupService {

    public static final String DEDUP_KEY_PREFIX = "notification:dedup:";

    public enum Channel {
        WS("ws"),
        MAIL("mail");

        private final String keySuffix;

        Channel(String keySuffix) {
            this.keySuffix = keySuffix;
        }
    }

    private final StringRedisTemplate redisTemplate;
    private final Duration dedupTtl;

    public NotificationDedupService(
            StringRedisTemplate redisTemplate,
            @Value("${notification.dedup.ttl-seconds:86400}") long dedupTtlSeconds) {
        if (dedupTtlSeconds <= 0) {
            throw new IllegalArgumentException("notification.dedup.ttl-seconds must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.dedupTtl = Duration.ofSeconds(dedupTtlSeconds);
    }

    public boolean tryMarkProcessed(UUID notificationIdf, Channel channel) {
        Objects.requireNonNull(channel, "channel");
        if (notificationIdf == null) {
            return true;
        }
        Boolean marked = redisTemplate.opsForValue()
                .setIfAbsent(dedupKey(notificationIdf, channel), "1", dedupTtl);
        return Boolean.TRUE.equals(marked);
    }

    public void unmark(UUID notificationIdf, Channel channel) {
        Objects.requireNonNull(channel, "channel");
        if (notificationIdf == null) {
            return;
        }
        redisTemplate.delete(dedupKey(notificationIdf, channel));
    }

    private static String dedupKey(UUID notificationIdf, Channel channel) {
        return DEDUP_KEY_PREFIX + notificationIdf + ":" + channel.keySuffix;
    }
}
