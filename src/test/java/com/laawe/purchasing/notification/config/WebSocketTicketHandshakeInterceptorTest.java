package com.laawe.purchasing.notification.config;

import com.laawe.purchasing.notification.service.WebSocketTicketService;
import com.laawe.purchasing.notification.websocket.NotificationWebSocketHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.socket.WebSocketHandler;

import java.security.Principal;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WebSocketTicketHandshakeInterceptorTest {

    private WebSocketTicketService webSocketTicketService;
    private WebSocketConfig.TicketHandshakeInterceptor interceptor;

    @BeforeEach
    void setUp() {
        webSocketTicketService = mock(WebSocketTicketService.class);
        interceptor = new WebSocketConfig.TicketHandshakeInterceptor(webSocketTicketService);
    }

    @Test
    void validTicketEstablishesPrincipalAndAttributes() {
        when(webSocketTicketService.consumeTicket("valid-ticket")).thenReturn(Optional.of("user-1"));
        Map<String, Object> attributes = new HashMap<>();

        boolean allowed = interceptor.beforeHandshake(
                request("/ws/notifications", "ticket=valid-ticket"),
                response(),
                mock(WebSocketHandler.class),
                attributes);

        assertThat(allowed).isTrue();
        assertThat(attributes.get(NotificationWebSocketHandler.USERNAME_ATTRIBUTE)).isEqualTo("user-1");
        assertThat(attributes.get(WebSocketConfig.PRINCIPAL_ATTRIBUTE)).isInstanceOf(Principal.class);
        assertThat(((Principal) attributes.get(WebSocketConfig.PRINCIPAL_ATTRIBUTE)).getName())
                .isEqualTo("user-1");
    }

    @Test
    void missingTicketIsRejectedWithUnauthorized() {
        Map<String, Object> attributes = new HashMap<>();
        MockHttpServletResponse servletResponse = new MockHttpServletResponse();

        boolean allowed = interceptor.beforeHandshake(
                request("/ws/notifications", null),
                new ServletServerHttpResponse(servletResponse),
                mock(WebSocketHandler.class),
                attributes);

        assertThat(allowed).isFalse();
        assertThat(servletResponse.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED.value());
        assertThat(attributes).isEmpty();
    }

    @Test
    void usernameQueryParameterCannotAuthenticate() {
        Map<String, Object> attributes = new HashMap<>();
        MockHttpServletResponse servletResponse = new MockHttpServletResponse();

        boolean allowed = interceptor.beforeHandshake(
                request("/ws/notifications", "username=admin"),
                new ServletServerHttpResponse(servletResponse),
                mock(WebSocketHandler.class),
                attributes);

        assertThat(allowed).isFalse();
        assertThat(servletResponse.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED.value());
        assertThat(attributes).isEmpty();
    }

    @Test
    void expiredTicketIsRejectedWithUnauthorized() {
        when(webSocketTicketService.consumeTicket("expired-ticket")).thenReturn(Optional.empty());
        MockHttpServletResponse servletResponse = new MockHttpServletResponse();

        boolean allowed = interceptor.beforeHandshake(
                request("/ws/notifications", "ticket=expired-ticket"),
                new ServletServerHttpResponse(servletResponse),
                mock(WebSocketHandler.class),
                new HashMap<>());

        assertThat(allowed).isFalse();
        assertThat(servletResponse.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED.value());
    }

    @Test
    void ticketStoreFailureIsRejectedWithServiceUnavailable() {
        when(webSocketTicketService.consumeTicket("any-ticket"))
                .thenThrow(new RedisConnectionFailureException("connection refused"));
        MockHttpServletResponse servletResponse = new MockHttpServletResponse();

        boolean allowed = interceptor.beforeHandshake(
                request("/ws/notifications", "ticket=any-ticket"),
                new ServletServerHttpResponse(servletResponse),
                mock(WebSocketHandler.class),
                new HashMap<>());

        assertThat(allowed).isFalse();
        assertThat(servletResponse.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value());
    }

    @Test
    void reusedTicketIsRejectedAfterFirstUse() {
        when(webSocketTicketService.consumeTicket("reused-ticket"))
                .thenReturn(Optional.of("user-1"), Optional.empty());

        boolean first = interceptor.beforeHandshake(
                request("/ws/notifications", "ticket=reused-ticket"),
                response(),
                mock(WebSocketHandler.class),
                new HashMap<>());
        MockHttpServletResponse secondResponse = new MockHttpServletResponse();
        boolean second = interceptor.beforeHandshake(
                request("/ws/notifications", "ticket=reused-ticket"),
                new ServletServerHttpResponse(secondResponse),
                mock(WebSocketHandler.class),
                new HashMap<>());

        assertThat(first).isTrue();
        assertThat(second).isFalse();
        assertThat(secondResponse.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED.value());
    }

    private ServletServerHttpRequest request(String path, String query) {
        MockHttpServletRequest servletRequest = new MockHttpServletRequest("GET", path);
        if (query != null) {
            servletRequest.setQueryString(query);
        }
        return new ServletServerHttpRequest(servletRequest);
    }

    private ServletServerHttpResponse response() {
        return new ServletServerHttpResponse(new MockHttpServletResponse());
    }
}
