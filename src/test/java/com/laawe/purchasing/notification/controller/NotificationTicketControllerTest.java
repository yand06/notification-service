package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.constant.GatewayHeaders;
import com.laawe.purchasing.common.exception.GlobalExceptionHandler;
import com.laawe.purchasing.notification.config.SecurityConfig;
import com.laawe.purchasing.notification.config.SecurityExceptionHandler;
import com.laawe.purchasing.notification.service.WebSocketTicketService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = NotificationTicketController.class)
@Import({
        GlobalExceptionHandler.class,
        SecurityConfig.class,
        SecurityExceptionHandler.class
})
@ActiveProfiles("test")
class NotificationTicketControllerTest {

    private static final String GATEWAY_SECRET = "test-gateway-secret";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private WebSocketTicketService webSocketTicketService;

    @Test
    void issueTicketWithoutGatewayHeadersReturnsUnauthorized() throws Exception {
        mockMvc.perform(post("/api/v1/notification/tickets"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("07"));

        verifyNoInteractions(webSocketTicketService);
    }

    @Test
    void issueTicketWithWrongGatewaySecretReturnsUnauthorized() throws Exception {
        mockMvc.perform(post("/api/v1/notification/tickets")
                        .header(GatewayHeaders.GATEWAY_SECRET, "wrong-secret")
                        .header(GatewayHeaders.USER_ID, "user-1"))
                .andExpect(status().isUnauthorized());

        verifyNoInteractions(webSocketTicketService);
    }

    @Test
    void issueTicketWithGatewayIdentityReturnsTicket() throws Exception {
        when(webSocketTicketService.issueTicket("user-1"))
                .thenReturn(new WebSocketTicketService.IssuedTicket("ticket-1", 60));

        mockMvc.perform(post("/api/v1/notification/tickets")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_USER"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.code").value("00"))
                .andExpect(jsonPath("$.data.ticket").value("ticket-1"))
                .andExpect(jsonPath("$.data.expiresInSeconds").value(60));

        verify(webSocketTicketService).issueTicket("user-1");
    }
}
