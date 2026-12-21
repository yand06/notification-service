package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.constant.GatewayHeaders;
import com.laawe.purchasing.common.constant.ResponseCode;
import com.laawe.purchasing.common.exception.BusinessException;
import com.laawe.purchasing.common.exception.GlobalExceptionHandler;
import com.laawe.purchasing.notification.config.SecurityConfig;
import com.laawe.purchasing.notification.config.SecurityExceptionHandler;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService.DlqReplayView;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = NotificationDlqController.class)
@Import({
        GlobalExceptionHandler.class,
        SecurityConfig.class,
        SecurityExceptionHandler.class
})
@ActiveProfiles("test")
class NotificationDlqControllerTest {

    private static final String GATEWAY_SECRET = "test-gateway-secret";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private DlqReplayService dlqReplayService;

    @AfterEach
    void clearSecurityContext() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void inspectWithoutGatewayHeadersReturnsUnauthorized() throws Exception {
        mockMvc.perform(get("/api/v1/notification/dlq"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("07"));
    }

    @Test
    void inspectWithUserRoleReturnsForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/notification/dlq")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_USER"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("06"));
    }

    @Test
    void inspectWithAdminRoleReturnsOk() throws Exception {
        when(dlqReplayService.inspect(20)).thenReturn(List.of());

        mockMvc.perform(get("/api/v1/notification/dlq")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_ADMIN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("00"))
                .andExpect(jsonPath("$.data").isEmpty());
    }

    @Test
    void inspectWithCustomLimitPassesItThrough() throws Exception {
        when(dlqReplayService.inspect(5)).thenReturn(List.of());

        mockMvc.perform(get("/api/v1/notification/dlq")
                        .param("limit", "5")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_ADMIN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("00"));
    }

    @Test
    void replayWithAdminRoleReturnsOk() throws Exception {
        UUID idf = UUID.randomUUID();
        when(dlqReplayService.replay(3, 7L))
                .thenReturn(new DlqReplayView(3, 7L, 1, 42L, idf));

        mockMvc.perform(post("/api/v1/notification/dlq/replay")
                        .param("partition", "3")
                        .param("offset", "7")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_ADMIN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("00"))
                .andExpect(jsonPath("$.data.notificationIdf").value(idf.toString()));
    }

    @Test
    void replayPoisonMessageSurfacesInBody() throws Exception {
        when(dlqReplayService.replay(0, 0L))
                .thenThrow(new BusinessException(ResponseCode.BAD_REQUEST,
                        "fix the producer instead of replaying"));

        mockMvc.perform(post("/api/v1/notification/dlq/replay")
                        .param("partition", "0")
                        .param("offset", "0")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_ADMIN"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("02"))
                .andExpect(jsonPath("$.message").value("fix the producer instead of replaying"));
    }
}
