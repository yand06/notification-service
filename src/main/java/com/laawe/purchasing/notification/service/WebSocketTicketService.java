package com.laawe.purchasing.notification.service;

import com.laawe.purchasing.common.constant.WebSocketTicketConstants;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.Optional;

/**
 * Issues and consumes single-use WebSocket handshake tickets.
 *
 * <p>A ticket maps to the authenticated principal name ({@link java.security.Principal#getName()}).
 * For requests that pass through the API gateway that name is the gateway user id (a UUID), not a
 * display username. Tickets live in Redis under a dedicated key prefix with a short TTL and are
 * removed atomically on first use ({@code GETDEL}), so one ticket can authenticate at most one
 * handshake. Raw ticket values are never logged.</p>
 */
@Service
public class WebSocketTicketService {

    static final int TICKET_BYTES = 32;
    private static final int MAX_ISSUE_ATTEMPTS = 3;

    private final StringRedisTemplate redisTemplate;
    private final SecureRandom secureRandom;
    private final Duration ticketTtl;

    public WebSocketTicketService(
            StringRedisTemplate redisTemplate,
            @Value("${notification.websocket.ticket-ttl-seconds:60}") long ticketTtlSeconds) {
        if (ticketTtlSeconds <= 0) {
            throw new IllegalArgumentException("notification.websocket.ticket-ttl-seconds must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.secureRandom = new SecureRandom();
        this.ticketTtl = Duration.ofSeconds(ticketTtlSeconds);
    }

    public IssuedTicket issueTicket(String username) {
        if (!StringUtils.hasText(username)) {
            throw new IllegalArgumentException("username must not be null or blank");
        }
        for (int attempt = 0; attempt < MAX_ISSUE_ATTEMPTS; attempt++) {
            String ticket = generateTicket();
            Boolean stored = redisTemplate.opsForValue()
                    .setIfAbsent(WebSocketTicketConstants.TICKET_KEY_PREFIX + ticket, username, ticketTtl);
            if (Boolean.TRUE.equals(stored)) {
                return new IssuedTicket(ticket, ticketTtl.toSeconds());
            }
        }
        throw new IllegalStateException("Could not allocate a unique WebSocket ticket");
    }

    public Optional<String> consumeTicket(String ticket) {
        if (!StringUtils.hasText(ticket)) {
            return Optional.empty();
        }
        String username = redisTemplate.opsForValue().getAndDelete(WebSocketTicketConstants.TICKET_KEY_PREFIX + ticket);
        return Optional.ofNullable(username).filter(StringUtils::hasText);
    }

    private String generateTicket() {
        byte[] bytes = new byte[TICKET_BYTES];
        secureRandom.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public record IssuedTicket(String ticket, long expiresInSeconds) {
    }
}
