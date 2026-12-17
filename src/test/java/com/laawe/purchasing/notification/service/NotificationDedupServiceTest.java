package com.laawe.purchasing.notification.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationDedupServiceTest {

    private static final long TTL_SECONDS = 30L;

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private NotificationDedupService dedupService;

    @BeforeEach
    void setUp() {
        dedupService = new NotificationDedupService(redisTemplate, TTL_SECONDS);
    }

    @Test
    void tryMarkProcessedStoresKeyWithConfiguredTtl() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(
                NotificationDedupService.DEDUP_KEY_PREFIX + idf, "1", Duration.ofSeconds(TTL_SECONDS)))
                .thenReturn(true);

        assertTrue(dedupService.tryMarkProcessed(idf));

        verify(redisTemplate.opsForValue())
                .setIfAbsent("notification:dedup:" + idf, "1", Duration.ofSeconds(TTL_SECONDS));
    }

    @Test
    void tryMarkProcessedReturnsFalseForDuplicate() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(
                NotificationDedupService.DEDUP_KEY_PREFIX + idf, "1", Duration.ofSeconds(TTL_SECONDS)))
                .thenReturn(false);

        assertFalse(dedupService.tryMarkProcessed(idf));
    }

    @Test
    void unmarkDeletesKey() {
        UUID idf = UUID.randomUUID();

        dedupService.unmark(idf);

        verify(redisTemplate).delete(NotificationDedupService.DEDUP_KEY_PREFIX + idf);
    }

    @Test
    void nullIdfIsAlwaysProcessedWithoutRedis() {
        assertTrue(dedupService.tryMarkProcessed(null));

        dedupService.unmark(null);

        verifyNoInteractions(redisTemplate);
    }

    @Test
    void nonPositiveTtlIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new NotificationDedupService(redisTemplate, 0));
        assertThrows(IllegalArgumentException.class, () -> new NotificationDedupService(redisTemplate, -1));
    }

    @Test
    void redisFailureEscapesTryMarkProcessed() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new RedisConnectionFailureException("redis down"));

        assertThrows(RedisConnectionFailureException.class, () -> dedupService.tryMarkProcessed(idf));
    }

    @Test
    void unmarkFailureEscapesWhenRedisFails() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.delete(anyString())).thenThrow(new RedisConnectionFailureException("redis down"));

        assertThrows(RedisConnectionFailureException.class, () -> dedupService.unmark(idf));
    }
}
