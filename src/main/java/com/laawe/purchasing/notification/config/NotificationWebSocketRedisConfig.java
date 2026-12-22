package com.laawe.purchasing.notification.config;

import com.laawe.purchasing.notification.websocket.NotificationWebSocketBroadcaster;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.nio.charset.StandardCharsets;

/**
 * Wires the Redis pub/sub subscription that fans WebSocket notifications out across
 * notification-service instances.
 *
 * <p>{@link RedisMessageListenerContainer} is a {@code SmartLifecycle} bean, so Spring starts it
 * with the context and stops it (releasing the connection and listener thread) on shutdown. The
 * bean can be turned off with {@code notification.websocket.redis-listener-enabled=false} so
 * tests run without a Redis server.</p>
 */
@Configuration
public class NotificationWebSocketRedisConfig {

    @Bean
    @ConditionalOnProperty(
            name = "notification.websocket.redis-listener-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public RedisMessageListenerContainer notificationWebSocketListenerContainer(
            RedisConnectionFactory redisConnectionFactory,
            NotificationWebSocketBroadcaster notificationWebSocketBroadcaster,
            @Value("${notification.websocket.broadcast-channel:notification:ws:broadcast}") String channel
    ) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(redisConnectionFactory);
        container.addMessageListener(
                (message, pattern) -> notificationWebSocketBroadcaster.onBroadcastMessage(
                        new String(message.getBody(), StandardCharsets.UTF_8)),
                new ChannelTopic(channel));
        return container;
    }
}
