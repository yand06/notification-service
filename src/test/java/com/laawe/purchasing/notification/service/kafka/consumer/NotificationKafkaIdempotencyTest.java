package com.laawe.purchasing.notification.service.kafka.consumer;

import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketBroadcaster;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {"system-notifications", "system-notifications-dlt"},
        brokerProperties = {"auto.create.topics.enable=false"}
)
@TestPropertySource(properties = {
        "spring.kafka.listener.auto-startup=true",
        "spring.kafka.consumer.group-id=idempotency-test-group"
})
class NotificationKafkaIdempotencyTest {

    private static final String CONSUME_TOPIC = "system-notifications";

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @MockitoBean
    private StringRedisTemplate redisTemplate;

    @MockitoBean
    private NotificationWebSocketBroadcaster notificationWebSocketBroadcaster;

    @MockitoBean
    private NotificationMailService notificationMailService;

    private ValueOperations<String, String> valueOperations;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        valueOperations = mock(ValueOperations.class);
        Map<String, String> seen = new ConcurrentHashMap<>();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenAnswer(invocation -> {
                    String key = invocation.getArgument(0);
                    String value = invocation.getArgument(1);
                    return seen.putIfAbsent(key, value) == null;
                });
    }

    @Test
    void duplicateKafkaEventIsProcessedOnce() {
        UUID idf = UUID.randomUUID();
        NotificationRequest request = NotificationRequest.builder()
                .notificationIdf(idf)
                .notificationType("PURCHASE_ORDER_APPROVED")
                .serviceName("PURCHASING-SERVICE")
                .recipientUsername("buyer")
                .recipientEmail("buyer@purchasing.local")
                .subject("Purchase order approved")
                .message("Your purchase order was approved")
                .build();

        kafkaTemplate.send(CONSUME_TOPIC, idf.toString(), request);
        kafkaTemplate.send(CONSUME_TOPIC, idf.toString(), request);
        kafkaTemplate.flush();

        verify(valueOperations, timeout(15000).times(2)).setIfAbsent(
                "notification:dedup:" + idf + ":ws", "1", Duration.ofSeconds(86400));
        verify(valueOperations, timeout(15000).times(2)).setIfAbsent(
                "notification:dedup:" + idf + ":mail", "1", Duration.ofSeconds(86400));
        verify(notificationWebSocketBroadcaster, times(1)).broadcastNotification(any());
        verify(notificationMailService, times(1)).send(any());
    }
}
