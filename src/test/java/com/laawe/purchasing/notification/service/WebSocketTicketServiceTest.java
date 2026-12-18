package com.laawe.purchasing.notification.service;

import com.laawe.purchasing.common.constant.WebSocketTicketConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.Base64;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WebSocketTicketServiceTest {

    private static final Duration TTL = Duration.ofSeconds(60);

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private WebSocketTicketService webSocketTicketService;

    @BeforeEach
    void setUp() {
        webSocketTicketService = new WebSocketTicketService(redisTemplate, TTL.toSeconds());
    }

    @Test
    void issueTicketStoresUsernameWithTtl() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), eq("user-1"), eq(TTL))).thenReturn(true);

        WebSocketTicketService.IssuedTicket issued = webSocketTicketService.issueTicket("user-1");

        assertThat(issued.ticket()).isNotBlank();
        assertThat(issued.ticket()).hasSize(Base64.getUrlEncoder().withoutPadding()
                .encodeToString(new byte[WebSocketTicketService.TICKET_BYTES]).length());
        assertThat(issued.ticket()).doesNotContain("=", "+", "/");
        assertThat(issued.expiresInSeconds()).isEqualTo(60);

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(valueOperations).setIfAbsent(keyCaptor.capture(), eq("user-1"), eq(TTL));
        assertThat(keyCaptor.getValue())
                .isEqualTo(WebSocketTicketConstants.TICKET_KEY_PREFIX + issued.ticket());
    }

    @Test
    void issueTicketGeneratesUniqueTickets() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), eq("user-1"), eq(TTL))).thenReturn(true);

        String first = webSocketTicketService.issueTicket("user-1").ticket();
        String second = webSocketTicketService.issueTicket("user-1").ticket();

        assertThat(first).isNotEqualTo(second);
    }

    @Test
    void issueTicketRejectsBlankUsername() {
        assertThatThrownBy(() -> webSocketTicketService.issueTicket(" "))
                .isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(redisTemplate);
    }

    @Test
    void consumeTicketReturnsUsernameOnceForValidTicket() {
        String key = WebSocketTicketConstants.TICKET_KEY_PREFIX + "valid-ticket";
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.getAndDelete(key)).thenReturn("user-1", (String) null);

        assertThat(webSocketTicketService.consumeTicket("valid-ticket")).contains("user-1");
        assertThat(webSocketTicketService.consumeTicket("valid-ticket")).isEmpty();
    }

    @Test
    void consumeTicketRejectsExpiredTicket() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.getAndDelete(WebSocketTicketConstants.TICKET_KEY_PREFIX + "expired"))
                .thenReturn(null);

        assertThat(webSocketTicketService.consumeTicket("expired")).isEmpty();
    }

    @Test
    void consumeTicketRejectsMissingTicketWithoutRedisLookup() {
        assertThat(webSocketTicketService.consumeTicket(null)).isEmpty();
        assertThat(webSocketTicketService.consumeTicket("  ")).isEmpty();

        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    void issuedAndConsumedKeysUseSharedTicketKeyPrefix() {
        assertThat(WebSocketTicketConstants.TICKET_KEY_PREFIX).isEqualTo("notification:ws:ticket:");

        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(anyString(), eq("user-1"), eq(TTL))).thenReturn(true);

        WebSocketTicketService.IssuedTicket issued = webSocketTicketService.issueTicket("user-1");

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(valueOperations).setIfAbsent(keyCaptor.capture(), eq("user-1"), eq(TTL));
        assertThat(keyCaptor.getValue())
                .isEqualTo(WebSocketTicketConstants.TICKET_KEY_PREFIX + issued.ticket());

        when(valueOperations.getAndDelete(WebSocketTicketConstants.TICKET_KEY_PREFIX + issued.ticket()))
                .thenReturn("user-1");
        assertThat(webSocketTicketService.consumeTicket(issued.ticket())).contains("user-1");
    }
}
