package com.laawe.purchasing.notification.service.kafka;

import com.laawe.purchasing.common.constant.ResponseCode;
import com.laawe.purchasing.common.exception.BusinessException;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService.DlqRecordView;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService.DlqReplayView;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 2,
        topics = {"system-notifications", "system-notifications-dlt"},
        brokerProperties = {"auto.create.topics.enable=false"}
)
class DlqReplayServiceTest {

    private static final String CONSUME_TOPIC = "system-notifications";
    private static final String DLT_TOPIC = "system-notifications-dlt";

    @Autowired
    private DlqReplayService dlqReplayService;

    @Autowired
    private KafkaTemplate<String, byte[]> dltKafkaTemplate;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Test
    void inspectReportsParseStatusAndSortsByPartitionOffset() throws Exception {
        UUID idfA = UUID.randomUUID();
        UUID idfB = UUID.randomUUID();
        seed(0, "insp-ok", okJson(idfA), "boom");
        seed(1, "insp-ok2", okJson(idfB), null);
        seed(0, "insp-poison", "{not-json", "deserialization failed");
        seed(0, "insp-no-idf", "{}", null);

        List<DlqRecordView> views = dlqReplayService.inspect(100);

        DlqRecordView ok = viewByKey(views, "insp-ok");
        assertThat(ok.parseable()).isTrue();
        assertThat(ok.notificationIdf()).isEqualTo(idfA);
        assertThat(ok.exceptionMessage()).isEqualTo("boom");
        assertThat(ok.originalTopic()).isEqualTo(CONSUME_TOPIC);
        assertThat(ok.payload()).contains(idfA.toString());

        DlqRecordView poison = viewByKey(views, "insp-poison");
        assertThat(poison.parseable()).isFalse();
        assertThat(poison.notificationIdf()).isNull();

        DlqRecordView noIdf = viewByKey(views, "insp-no-idf");
        assertThat(noIdf.parseable()).isTrue();
        assertThat(noIdf.notificationIdf()).isNull();

        for (int i = 1; i < views.size(); i++) {
            DlqRecordView previous = views.get(i - 1);
            DlqRecordView current = views.get(i);
            assertThat(previous.partition()).isLessThanOrEqualTo(current.partition());
            if (previous.partition() == current.partition()) {
                assertThat(previous.offset()).isLessThan(current.offset());
            }
        }
    }

    @Test
    void replayRepublishesBytesAndStripsDltHeaders() throws Exception {
        UUID idf = UUID.randomUUID();
        String payload = okJson(idf);
        RecordMetadata seeded = seed(0, "replay-key", payload, "boom");

        DlqReplayView view = dlqReplayService.replay(0, seeded.offset());

        assertThat(view.dltPartition()).isEqualTo(0);
        assertThat(view.dltOffset()).isEqualTo(seeded.offset());
        assertThat(view.notificationIdf()).isEqualTo(idf);
        assertThat(view.mainPartition()).isGreaterThanOrEqualTo(0);

        ConsumerRecord<String, byte[]> main = awaitMainRecord("replay-key");
        assertThat(main).isNotNull();
        assertThat(new String(main.value(), StandardCharsets.UTF_8)).isEqualTo(payload);
        assertThat(main.headers().lastHeader("kafka_dlt-exception-message")).isNull();
        assertThat(main.headers().lastHeader("kafka_dlt-original-topic")).isNull();
        assertThat(main.headers().lastHeader("__TypeId__")).isNotNull();
    }

    @Test
    void replayRejectsPoisonRecordWithBadRequest() throws Exception {
        RecordMetadata seeded = seed(0, "poison-key", "{not-json", "boom");

        BusinessException ex = assertThrows(BusinessException.class,
                () -> dlqReplayService.replay(0, seeded.offset()));

        assertThat(ex.getResponseCode()).isEqualTo(ResponseCode.BAD_REQUEST);
        assertThat(ex.getMessage()).contains("fix the producer");
    }

    @Test
    void replayRejectsRecordWithoutIdf() throws Exception {
        RecordMetadata seeded = seed(0, "no-idf-key", "{}", null);

        BusinessException ex = assertThrows(BusinessException.class,
                () -> dlqReplayService.replay(0, seeded.offset()));

        assertThat(ex.getResponseCode()).isEqualTo(ResponseCode.BAD_REQUEST);
        assertThat(ex.getMessage()).contains("notificationIdf");
    }

    @Test
    void replayUnknownOffsetReturnsNotFound() {
        BusinessException ex = assertThrows(BusinessException.class,
                () -> dlqReplayService.replay(0, 999_999L));

        assertThat(ex.getResponseCode()).isEqualTo(ResponseCode.DATA_NOT_FOUND);
    }

    @Test
    void replayUnknownPartitionReturnsNotFound() {
        BusinessException ex = assertThrows(BusinessException.class,
                () -> dlqReplayService.replay(7, 0L));

        assertThat(ex.getResponseCode()).isEqualTo(ResponseCode.DATA_NOT_FOUND);
    }

    @Test
    void inspectRejectsInvalidLimit() {
        BusinessException tooSmall = assertThrows(BusinessException.class,
                () -> dlqReplayService.inspect(0));
        BusinessException tooLarge = assertThrows(BusinessException.class,
                () -> dlqReplayService.inspect(101));

        assertThat(tooSmall.getResponseCode()).isEqualTo(ResponseCode.BAD_REQUEST);
        assertThat(tooLarge.getResponseCode()).isEqualTo(ResponseCode.BAD_REQUEST);
    }

    private static String okJson(UUID idf) {
        return "{\"notificationIdf\":\"" + idf
                + "\",\"notificationType\":\"PURCHASE_ORDER_APPROVED\""
                + ",\"serviceName\":\"PURCHASING-SERVICE\""
                + ",\"recipientUsername\":\"buyer\""
                + ",\"subject\":\"Purchase order approved\""
                + ",\"message\":\"Your purchase order was approved\"}";
    }

    private RecordMetadata seed(int partition, String key, String payload, String exceptionMessage)
            throws Exception {
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                DLT_TOPIC, partition, null, key, payload.getBytes(StandardCharsets.UTF_8));
        record.headers().add("__TypeId__",
                "com.laawe.purchasing.common.dto.NotificationRequest".getBytes(StandardCharsets.UTF_8));
        record.headers().add("kafka_dlt-original-topic",
                CONSUME_TOPIC.getBytes(StandardCharsets.UTF_8));
        record.headers().add("kafka_dlt-exception-fqcn",
                "org.springframework.kafka.listener.ListenerExecutionFailedException"
                        .getBytes(StandardCharsets.UTF_8));
        if (exceptionMessage != null) {
            record.headers().add("kafka_dlt-exception-message",
                    exceptionMessage.getBytes(StandardCharsets.UTF_8));
        }
        return dltKafkaTemplate.send(record).get(10, TimeUnit.SECONDS).getRecordMetadata();
    }

    private static DlqRecordView viewByKey(List<DlqRecordView> views, String key) {
        return views.stream()
                .filter(view -> key.equals(view.key()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No DLT view with key " + key));
    }

    private ConsumerRecord<String, byte[]> awaitMainRecord(String key) {
        try (Consumer<String, byte[]> consumer = createConsumer("dlq-verify-" + UUID.randomUUID())) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(CONSUME_TOPIC)) {
                partitions.add(new TopicPartition(CONSUME_TOPIC, info.partition()));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> record : records) {
                    if (key.equals(record.key())) {
                        return record;
                    }
                }
            }
        }
        return null;
    }

    private Consumer<String, byte[]> createConsumer(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer());
    }
}
