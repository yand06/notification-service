package com.laawe.purchasing.notification.service.kafka;

import com.laawe.purchasing.notification.service.NotificationMailService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketBroadcaster;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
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
        "spring.kafka.consumer.group-id=dlq-dedup-test-group"
})
class DlqReplayDedupTest {

    private static final String CONSUME_TOPIC = "system-notifications";
    private static final String DLT_TOPIC = "system-notifications-dlt";

    @Autowired
    private KafkaTemplate<String, byte[]> dltKafkaTemplate;

    @Autowired
    private DlqReplayService dlqReplayService;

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
    void replayedRecordIsDeliveredOnceThenSkippedByDedup() throws Exception {
        UUID idf = UUID.randomUUID();
        String payload = "{\"notificationIdf\":\"" + idf
                + "\",\"notificationType\":\"PURCHASE_ORDER_APPROVED\""
                + ",\"serviceName\":\"PURCHASING-SERVICE\""
                + ",\"recipientUsername\":\"buyer\""
                + ",\"subject\":\"Purchase order approved\""
                + ",\"message\":\"Your purchase order was approved\"}";
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                DLT_TOPIC, 0, null, idf.toString(), payload.getBytes(StandardCharsets.UTF_8));
        record.headers().add("kafka_dlt-exception-message",
                "boom".getBytes(StandardCharsets.UTF_8));
        RecordMetadata seeded = dltKafkaTemplate.send(record)
                .get(10, TimeUnit.SECONDS).getRecordMetadata();

        dlqReplayService.replay(0, seeded.offset());
        verify(notificationWebSocketBroadcaster, timeout(15000).times(1))
                .broadcastNotification(any());

        dlqReplayService.replay(0, seeded.offset());
        verify(valueOperations, timeout(15000).times(2))
                .setIfAbsent("notification:dedup:" + idf + ":ws", "1", Duration.ofSeconds(86400));
        verify(notificationWebSocketBroadcaster, after(2000).times(1))
                .broadcastNotification(any());
        verify(notificationMailService, never()).send(any());
    }
}
