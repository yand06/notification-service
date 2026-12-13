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
import org.springframework.web.util.UriComponentsBuilder;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * Per-recipient WebSocket fan-out. The handshake username is taken from the {@code username}
 * session attribute or the {@code ?username=} query parameter; real deployments must
 * authenticate the handshake, since any client can claim a username.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class NotificationWebSocketHandler extends TextWebSocketHandler {

    public static final String USERNAME_ATTRIBUTE = "username";
    private static final String USERNAME_PARAMETER = "username";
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
        sessionsByUsername.computeIfAbsent(username, key -> new CopyOnWriteArraySet<>()).add(decorated);
        log.debug("WEBSOCKET CONNECTED --- {} FOR USER --- {}", session.getId(), username);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String username = resolveUsername(session);
        if (username != null && sessionsByUsername.containsKey(username)) {
            removeSession(sessionsByUsername.get(username), session);
        } else {
            sessionsByUsername.values().forEach(sessions -> removeSession(sessions, session));
        }
        sessionsByUsername.entrySet().removeIf(entry -> entry.getValue().isEmpty());
        log.debug("WEBSOCKET DISCONNECTED --- {}", session.getId());
    }

    public void broadcastNotification(NotificationRequest request) {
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
                sessions.remove(session);
                continue;
            }
            try {
                session.sendMessage(message);
            } catch (Exception e) {
                log.warn("FAILED TO SEND WEBSOCKET MESSAGE TO SESSION --- {}. ERROR --- {}",
                        session.getId(), e.getMessage());
                sessions.remove(session);
            }
        }
        if (sessions.isEmpty()) {
            sessionsByUsername.remove(username, sessions);
        }
    }

    private void removeSession(Set<WebSocketSession> sessions, WebSocketSession session) {
        sessions.removeIf(candidate -> candidate == session
                || Objects.equals(candidate.getId(), session.getId()));
    }

    private String resolveUsername(WebSocketSession session) {
        Map<String, Object> attributes = session.getAttributes();
        Object attribute = attributes != null ? attributes.get(USERNAME_ATTRIBUTE) : null;
        if (attribute instanceof String username && StringUtils.hasText(username)) {
            return username;
        }
        URI uri = session.getUri();
        if (uri != null) {
            String username = UriComponentsBuilder.fromUri(uri).build().getQueryParams()
                    .getFirst(USERNAME_PARAMETER);
            if (StringUtils.hasText(username)) {
                return username;
            }
        }
        return null;
    }
}
