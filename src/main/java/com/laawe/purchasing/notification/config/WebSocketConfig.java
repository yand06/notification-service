package com.laawe.purchasing.notification.config;

import com.laawe.purchasing.notification.service.WebSocketTicketService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.server.HandshakeInterceptor;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;
import org.springframework.web.util.UriComponentsBuilder;

import java.security.Principal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.laawe.purchasing.notification.constant.AppConstant.WEBSOCKET_PATH;

@Configuration
@EnableWebSocket
@RequiredArgsConstructor
@Slf4j
public class WebSocketConfig implements WebSocketConfigurer {

    public static final String TICKET_PARAMETER = "ticket";
    public static final String PRINCIPAL_ATTRIBUTE = "principal";

    private final NotificationWebSocketHandler notificationWebSocketHandler;
    private final WebSocketTicketService webSocketTicketService;

    @Value("${notification.websocket.allowed-origin-patterns:http://localhost:3000,http://127.0.0.1:3000}")
    private String allowedOriginPatterns;

    @Value("${notification.websocket.allow-any-origin:false}")
    private boolean allowAnyOrigin;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        List<String> originPatterns = parseOriginPatterns(allowedOriginPatterns, allowAnyOrigin);
        registry.addHandler(notificationWebSocketHandler, WEBSOCKET_PATH)
                .addInterceptors(new TicketHandshakeInterceptor(webSocketTicketService))
                .setHandshakeHandler(new TicketHandshakeHandler())
                .setAllowedOriginPatterns(originPatterns.toArray(String[]::new));
    }

    /**
     * Splits and trims origin patterns and drops blank entries. A bare {@code *} disables the origin
     * check entirely, so it is only accepted when the explicit dev setting is enabled.
     */
    static List<String> parseOriginPatterns(String rawPatterns, boolean allowAnyOrigin) {
        List<String> patterns = new ArrayList<>();
        if (rawPatterns == null) {
            return patterns;
        }
        for (String candidate : rawPatterns.split(",")) {
            String pattern = candidate.trim();
            if (pattern.isEmpty()) {
                continue;
            }
            if ("*".equals(pattern) && !allowAnyOrigin) {
                throw new IllegalStateException(
                        "notification.websocket.allowed-origin-patterns must not contain a bare '*' "
                                + "unless notification.websocket.allow-any-origin=true");
            }
            patterns.add(pattern);
        }
        return patterns;
    }

    /**
     * Authenticates the handshake with a single-use ticket. The ticket is read from the
     * {@code ticket} query parameter and consumed atomically in Redis; missing, expired and
     * already-used tickets all reject the handshake with HTTP 401. A {@code username} query
     * parameter is never consulted.
     */
    static class TicketHandshakeInterceptor implements HandshakeInterceptor {

        private final WebSocketTicketService webSocketTicketService;

        TicketHandshakeInterceptor(WebSocketTicketService webSocketTicketService) {
            this.webSocketTicketService = webSocketTicketService;
        }

        @Override
        public boolean beforeHandshake(
                ServerHttpRequest request,
                ServerHttpResponse response,
                WebSocketHandler wsHandler,
                Map<String, Object> attributes
        ) {
            String ticket = UriComponentsBuilder.fromUri(request.getURI()).build()
                    .getQueryParams().getFirst(TICKET_PARAMETER);
            Optional<String> username;
            try {
                username = webSocketTicketService.consumeTicket(ticket);
            } catch (DataAccessException ex) {
                response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                log.error("WEBSOCKET HANDSHAKE REJECTED: TICKET STORE UNAVAILABLE --- {}", ex.getMessage());
                return false;
            }
            if (username.isEmpty()) {
                response.setStatusCode(HttpStatus.UNAUTHORIZED);
                log.warn("WEBSOCKET HANDSHAKE REJECTED: MISSING, EXPIRED OR REUSED TICKET");
                return false;
            }
            String user = username.get();
            attributes.put(NotificationWebSocketHandler.USERNAME_ATTRIBUTE, user);
            attributes.put(PRINCIPAL_ATTRIBUTE, new UsernamePasswordAuthenticationToken(user, null, List.of()));
            return true;
        }

        @Override
        public void afterHandshake(
                ServerHttpRequest request,
                ServerHttpResponse response,
                WebSocketHandler wsHandler,
                Exception exception
        ) {
        }
    }

    /**
     * Uses the principal established by {@link TicketHandshakeInterceptor} for the session, so
     * the WebSocket session is bound to the ticket owner instead of the servlet request.
     */
    static class TicketHandshakeHandler extends DefaultHandshakeHandler {

        @Override
        protected Principal determineUser(
                ServerHttpRequest request,
                WebSocketHandler wsHandler,
                Map<String, Object> attributes
        ) {
            Object principal = attributes.get(PRINCIPAL_ATTRIBUTE);
            if (principal instanceof Principal resolved) {
                return resolved;
            }
            return super.determineUser(request, wsHandler, attributes);
        }
    }
}
