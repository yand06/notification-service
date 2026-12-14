package com.laawe.purchasing.notification.websocket;

import com.laawe.purchasing.notification.service.WebSocketTicketService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class NotificationWebSocketHandshakeIntegrationTest {

    private static final long TIMEOUT_SECONDS = 5;
    private static final String DISALLOWED_ORIGIN = "http://evil.example";
    private static final String ALLOWED_ORIGIN = "http://localhost:3000";

    @LocalServerPort
    private int port;

    @MockitoBean
    private WebSocketTicketService webSocketTicketService;

    private final StandardWebSocketClient webSocketClient = new StandardWebSocketClient();
    private final WebSocketHandler clientHandler = new TextWebSocketHandler();

    @Test
    void handshakeWithValidTicketIsAccepted() throws Exception {
        when(webSocketTicketService.consumeTicket("valid-ticket")).thenReturn(Optional.of("user-1"));

        WebSocketSession session = connect("?ticket=valid-ticket");

        assertThat(session.isOpen()).isTrue();
        session.close();
    }

    @Test
    void handshakeWithoutTicketIsRejectedWithUnauthorized() throws Exception {
        assertThat(handshakeStatus("", ALLOWED_ORIGIN)).isEqualTo(401);
    }

    @Test
    void handshakeWithUsernameQueryParameterIsRejectedWithUnauthorized() throws Exception {
        assertThat(handshakeStatus("?username=admin", ALLOWED_ORIGIN)).isEqualTo(401);
    }

    @Test
    void handshakeWithReusedTicketIsRejectedWithUnauthorized() throws Exception {
        when(webSocketTicketService.consumeTicket("reused-ticket"))
                .thenReturn(Optional.of("user-1"), Optional.empty());

        WebSocketSession session = connect("?ticket=reused-ticket");
        session.close();

        assertThat(handshakeStatus("?ticket=reused-ticket", ALLOWED_ORIGIN)).isEqualTo(401);
    }

    @Test
    void handshakeWithExpiredTicketIsRejectedWithUnauthorized() throws Exception {
        when(webSocketTicketService.consumeTicket("expired-ticket")).thenReturn(Optional.empty());

        assertThat(handshakeStatus("?ticket=expired-ticket", ALLOWED_ORIGIN)).isEqualTo(401);
    }

    @Test
    void handshakeWithTicketStoreFailureIsRejectedWithServiceUnavailable() throws Exception {
        when(webSocketTicketService.consumeTicket("any-ticket"))
                .thenThrow(new RedisConnectionFailureException("connection refused"));

        assertThat(handshakeStatus("?ticket=any-ticket", ALLOWED_ORIGIN)).isEqualTo(503);
    }

    @Test
    void handshakeFromDisallowedOriginIsRejected() throws Exception {
        when(webSocketTicketService.consumeTicket("valid-ticket")).thenReturn(Optional.of("user-1"));

        assertThat(handshakeStatus("?ticket=valid-ticket", DISALLOWED_ORIGIN)).isEqualTo(403);
    }

    private WebSocketSession connect(String query) throws Exception {
        String url = "ws://localhost:" + port + "/ws/notifications" + query;
        return webSocketClient.execute(clientHandler, url).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private int handshakeStatus(String query, String origin) throws Exception {
        int timeoutMillis = (int) TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS);
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("localhost", port), timeoutMillis);
            socket.setSoTimeout(timeoutMillis);
            String request = "GET /ws/notifications" + query + " HTTP/1.1\r\n"
                    + "Host: localhost:" + port + "\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Sec-WebSocket-Version: 13\r\n"
                    + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                    + "Origin: " + origin + "\r\n"
                    + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String statusLine = reader.readLine();
            assertThat(statusLine).isNotNull();
            return Integer.parseInt(statusLine.split(" ")[1]);
        }
    }
}
