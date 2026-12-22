package com.laawe.purchasing.notification.service.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.laawe.purchasing.common.constant.ResponseCode;
import com.laawe.purchasing.common.dto.NotificationRequest;
import com.laawe.purchasing.common.exception.BusinessException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Operator tooling for the dead-letter topic: read records without touching the real consumer
 * group, and republish a single record to the main topic with the {@code kafka_dlt-*} headers
 * stripped. Replay is guarded by {@code notificationIdf} presence so the downstream per-channel
 * dedup marks can drop the duplicate delivery.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class DlqReplayService {

    static final String DLT_HEADER_PREFIX = "kafka_dlt-";

    private static final String OPERATOR_GROUP_ID = "dlq-operator";
    private static final int INSPECT_MAX_LIMIT = 100;
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    private static final long INSPECT_DEADLINE_MS = 5_000;
    private static final long REPLAY_DEADLINE_MS = 3_000;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, byte[]> dltKafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${notification-topic.consume-topic}")
    private String consumeTopic;

    @Value("${notification-topic.dead-letter-topic}")
    private String deadLetterTopic;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    public record DlqRecordView(
            int partition,
            long offset,
            String key,
            long timestamp,
            String payload,
            boolean parseable,
            UUID notificationIdf,
            String exceptionMessage,
            String originalTopic) {
    }

    public record DlqReplayView(
            int dltPartition,
            long dltOffset,
            int mainPartition,
            long mainOffset,
            UUID notificationIdf) {
    }

    public List<DlqRecordView> inspect(int limit) {
        if (limit < 1 || limit > INSPECT_MAX_LIMIT) {
            throw new BusinessException(ResponseCode.BAD_REQUEST,
                    "limit must be between 1 and " + INSPECT_MAX_LIMIT);
        }

        List<DlqRecordView> views = new ArrayList<>();
        try (Consumer<String, byte[]> consumer = createConsumer()) {
            List<TopicPartition> partitions = partitionsOf(consumer, deadLetterTopic);
            if (partitions.isEmpty()) {
                return List.of();
            }

            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.currentTimeMillis() + INSPECT_DEADLINE_MS;
            int emptyPolls = 0;
            while (views.size() < limit && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
                if (records.isEmpty()) {
                    if (++emptyPolls >= 2) {
                        break;
                    }
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, byte[]> record : records) {
                    views.add(toView(record));
                    if (views.size() >= limit) {
                        break;
                    }
                }
            }
        }

        views.sort(Comparator.comparingInt(DlqRecordView::partition)
                .thenComparingLong(DlqRecordView::offset));
        return views;
    }

    public DlqReplayView replay(int partition, long offset) {
        try (Consumer<String, byte[]> consumer = createConsumer()) {
            TopicPartition target = partitionsOf(consumer, deadLetterTopic).stream()
                    .filter(tp -> tp.partition() == partition)
                    .findFirst()
                    .orElseThrow(() -> new BusinessException(ResponseCode.DATA_NOT_FOUND,
                            "Dead-letter topic has no partition " + partition));

            consumer.assign(List.of(target));
            consumer.seek(target, offset);

            ConsumerRecord<String, byte[]> record = findByOffset(consumer, partition, offset);
            if (record == null) {
                throw new BusinessException(ResponseCode.DATA_NOT_FOUND,
                        "No record at partition " + partition + ", offset " + offset
                                + " (already removed, compacted, or wrong offset)");
            }

            NotificationRequest request = parse(record);
            if (request == null) {
                throw new BusinessException(ResponseCode.BAD_REQUEST,
                        "Record at partition " + partition + ", offset " + offset
                                + " is not a valid NotificationRequest; fix the producer instead of replaying");
            }
            if (request.getNotificationIdf() == null) {
                throw new BusinessException(ResponseCode.BAD_REQUEST,
                        "Record at partition " + partition + ", offset " + offset
                                + " has no notificationIdf; dedup cannot guard the replay");
            }

            ProducerRecord<String, byte[]> republished =
                    new ProducerRecord<>(consumeTopic, record.key(), record.value());
            for (Header header : record.headers()) {
                if (!header.key().startsWith(DLT_HEADER_PREFIX)) {
                    republished.headers().add(header);
                }
            }

            RecordMetadata metadata = send(republished);

            log.info("DLQ REPLAY --- dlt partition {} offset {} -> main partition {} offset {} --- idf {}",
                    partition, offset, metadata.partition(), metadata.offset(), request.getNotificationIdf());

            return new DlqReplayView(partition, offset, metadata.partition(), metadata.offset(),
                    request.getNotificationIdf());
        }
    }

    private ConsumerRecord<String, byte[]> findByOffset(
            Consumer<String, byte[]> consumer, int partition, long offset) {
        long deadline = System.currentTimeMillis() + REPLAY_DEADLINE_MS;
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(POLL_TIMEOUT);
            for (ConsumerRecord<String, byte[]> record : records) {
                if (record.partition() == partition && record.offset() == offset) {
                    return record;
                }
            }
        }
        return null;
    }

    private RecordMetadata send(ProducerRecord<String, byte[]> record) {
        try {
            return dltKafkaTemplate.send(record)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .getRecordMetadata();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BusinessException(ResponseCode.SERVICE_UNAVAILABLE, "Replay publish interrupted");
        } catch (ExecutionException | TimeoutException e) {
            throw new BusinessException(ResponseCode.SERVICE_UNAVAILABLE,
                    "Replay publish failed: " + e.getMessage());
        }
    }

    private DlqRecordView toView(ConsumerRecord<String, byte[]> record) {
        String payload = record.value() == null
                ? null
                : new String(record.value(), StandardCharsets.UTF_8);
        NotificationRequest request = parse(record);
        return new DlqRecordView(
                record.partition(),
                record.offset(),
                record.key(),
                record.timestamp(),
                payload,
                request != null,
                request == null ? null : request.getNotificationIdf(),
                headerValue(record, DLT_HEADER_PREFIX + "exception-message"),
                headerValue(record, DLT_HEADER_PREFIX + "original-topic"));
    }

    private NotificationRequest parse(ConsumerRecord<String, byte[]> record) {
        if (record.value() == null) {
            return null;
        }
        try {
            return objectMapper.readValue(record.value(), NotificationRequest.class);
        } catch (IOException e) {
            return null;
        }
    }

    private static String headerValue(ConsumerRecord<String, byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private Consumer<String, byte[]> createConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, OPERATOR_GROUP_ID);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private static List<TopicPartition> partitionsOf(Consumer<String, byte[]> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic);
        if (infos == null || infos.isEmpty()) {
            return List.of();
        }
        return infos.stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .sorted(Comparator.comparingInt(TopicPartition::partition))
                .toList();
    }
}
