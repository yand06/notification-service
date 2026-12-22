package com.laawe.purchasing.notification.service;

import com.laawe.purchasing.notification.service.NotificationDedupService.Channel;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationDedupServiceTest {

    private static final long TTL_SECONDS = 30L;
    private static final Duration TTL = Duration.ofSeconds(TTL_SECONDS);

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
    void tryMarkProcessedStoresPerChannelKeysWithConfiguredTtl() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), eq("1"), eq(TTL))).thenReturn(true);

        assertTrue(dedupService.tryMarkProcessed(idf, Channel.WS));
        assertTrue(dedupService.tryMarkProcessed(idf, Channel.MAIL));

        verify(valueOperations).setIfAbsent("notification:dedup:" + idf + ":ws", "1", TTL);
        verify(valueOperations).setIfAbsent("notification:dedup:" + idf + ":mail", "1", TTL);
    }

    @Test
    void tryMarkProcessedReturnsFalseForDuplicateOnThatChannel() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent("notification:dedup:" + idf + ":ws", "1", TTL))
                .thenReturn(false);

        assertFalse(dedupService.tryMarkProcessed(idf, Channel.WS));
    }

    @Test
    void unmarkDeletesOnlyThatChannelKey() {
        UUID idf = UUID.randomUUID();

        dedupService.unmark(idf, Channel.MAIL);

        verify(redisTemplate).delete("notification:dedup:" + idf + ":mail");
        verify(redisTemplate, never()).delete("notification:dedup:" + idf + ":ws");
    }

    @Test
    void nullIdfIsAlwaysProcessedWithoutRedis() {
        assertTrue(dedupService.tryMarkProcessed(null, Channel.WS));
        assertTrue(dedupService.tryMarkProcessed(null, Channel.MAIL));

        dedupService.unmark(null, Channel.MAIL);

        verifyNoInteractions(redisTemplate);
    }

    @Test
    void nullChannelIsRejected() {
        UUID idf = UUID.randomUUID();

        assertThrows(NullPointerException.class, () -> dedupService.tryMarkProcessed(idf, null));
        assertThrows(NullPointerException.class, () -> dedupService.unmark(idf, null));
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

        assertThrows(RedisConnectionFailureException.class,
                () -> dedupService.tryMarkProcessed(idf, Channel.WS));
    }

    @Test
    void unmarkFailureEscapesWhenRedisFails() {
        UUID idf = UUID.randomUUID();
        when(redisTemplate.delete(anyString())).thenThrow(new RedisConnectionFailureException("redis down"));

        assertThrows(RedisConnectionFailureException.class,
                () -> dedupService.unmark(idf, Channel.MAIL));
    }
}
