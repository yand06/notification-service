package com.laawe.purchasing.notification.websocket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.laawe.purchasing.common.dto.NotificationRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * Per-recipient WebSocket sessions on this instance. The handshake identity is the
 * {@code username} session attribute set by the one-time ticket authentication in
 * {@code WebSocketConfig}; query parameters are never trusted. Sessions without an identity
 * are closed.
 *
 * <p>This class only knows the sessions connected to the current JVM. Cross-instance fan-out
 * is done by {@link NotificationWebSocketBroadcaster}, which publishes to Redis and calls
 * {@link #deliverToLocalSessions(NotificationRequest)} on every instance, the origin included.</p>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class NotificationWebSocketHandler extends TextWebSocketHandler {

    public static final String USERNAME_ATTRIBUTE = "username";
    private static final int SEND_TIME_LIMIT_MS = 5000;
    private static final int BUFFER_SIZE_LIMIT_BYTES = 512 * 1024;

    private final ObjectMapper objectMapper;
    private final Map<String, Set<WebSocketSession>> sessionsByUsername = new ConcurrentHashMap<>();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws IOException {
        String username = resolveUsername(session);
        if (!StringUtils.hasText(username)) {
            log.warn("WEBSOCKET CONNECTION WITHOUT USERNAME REJECTED --- {}", session.getId());
            session.close(CloseStatus.POLICY_VIOLATION);
            return;
        }
        WebSocketSession decorated = new ConcurrentWebSocketSessionDecorator(
                session, SEND_TIME_LIMIT_MS, BUFFER_SIZE_LIMIT_BYTES);
        sessionsByUsername.compute(username, (key, sessions) -> {
            Set<WebSocketSession> target = sessions != null ? sessions : new CopyOnWriteArraySet<>();
            target.add(decorated);
            return target;
        });
        log.debug("WEBSOCKET CONNECTED --- {} FOR USER --- {}", session.getId(), username);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String username = resolveUsername(session);
        if (username != null) {
            removeSession(username, session);
        } else {
            List.copyOf(sessionsByUsername.keySet()).forEach(key -> removeSession(key, session));
        }
        log.debug("WEBSOCKET DISCONNECTED --- {}", session.getId());
    }

    /**
     * Sends the notification to the recipient's sessions registered on this instance only.
     * Closed and failing sessions are removed. Send failures are logged, never thrown, so one
     * broken session cannot fail the Kafka event or the fan-out to other sessions.
     */
    public void deliverToLocalSessions(NotificationRequest request) {
        String username = request.getRecipientUsername();
        if (!StringUtils.hasText(username)) {
            log.debug("NO RECIPIENT USERNAME FOR NOTIFICATION EVENT --- {}", request.getNotificationIdf());
            return;
        }
        Set<WebSocketSession> sessions = sessionsByUsername.get(username);
        if (sessions == null || sessions.isEmpty()) {
            log.debug("NO WEBSOCKET SESSIONS FOR USER --- {}. NOTIFICATION EVENT --- {}",
                    username, request.getNotificationIdf());
            return;
        }
        TextMessage message;
        try {
            message = new TextMessage(objectMapper.writeValueAsString(request));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "FAILED TO SERIALIZE NOTIFICATION EVENT --- " + request.getNotificationIdf(), e);
        }
        for (WebSocketSession session : sessions) {
            if (!session.isOpen()) {
                removeSession(username, session);
                continue;
            }
            try {
                session.sendMessage(message);
            } catch (Exception e) {
                log.warn("FAILED TO SEND WEBSOCKET MESSAGE TO SESSION --- {}. ERROR --- {}",
                        session.getId(), e.getMessage());
                removeSession(username, session);
            }
        }
    }

    /**
     * Removes one session and drops the username entry when its set becomes empty. Both happen
     * inside a single {@code computeIfPresent}, so a concurrent {@code compute} add cannot land in
     * a set that is being discarded.
     */
    private void removeSession(String username, WebSocketSession session) {
        sessionsByUsername.computeIfPresent(username, (key, sessions) -> {
            sessions.removeIf(candidate -> candidate == session
                    || Objects.equals(candidate.getId(), session.getId()));
            return sessions.isEmpty() ? null : sessions;
        });
    }

    private String resolveUsername(WebSocketSession session) {
        Map<String, Object> attributes = session.getAttributes();
        Object attribute = attributes != null ? attributes.get(USERNAME_ATTRIBUTE) : null;
        if (attribute instanceof String username && StringUtils.hasText(username)) {
            return username;
        }
        return null;
    }
}
