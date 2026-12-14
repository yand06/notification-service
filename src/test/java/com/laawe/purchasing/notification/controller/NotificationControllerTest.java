package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.constant.GatewayHeaders;
import com.laawe.purchasing.common.exception.GlobalExceptionHandler;
import com.laawe.purchasing.common.security.GatewayHeaderAuthenticationFilter;
import com.laawe.purchasing.notification.config.SecurityConfig;
import com.laawe.purchasing.notification.config.SecurityExceptionHandler;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {NotificationController.class, ProtectedTestController.class})
@Import({
        GlobalExceptionHandler.class,
        SecurityConfig.class,
        SecurityExceptionHandler.class
})
@ActiveProfiles("test")
class NotificationControllerTest {

    private static final String GATEWAY_SECRET = "test-gateway-secret";

    @Autowired
    private MockMvc mockMvc;

    @AfterEach
    void clearSecurityContext() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void healthReturnsOkWithoutGatewayHeaders() throws Exception {
        mockMvc.perform(get("/api/v1/notification/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("00"))
                .andExpect(jsonPath("$.data.service").value("NOTIFICATION-SERVICE"))
                .andExpect(jsonPath("$.data.status").value("UP"));
    }

    @Test
    void protectedEndpointWithoutGatewayHeadersReturnsUnauthorized() throws Exception {
        mockMvc.perform(get("/api/v1/notification/protected"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("07"));
    }

    @Test
    void protectedEndpointWithGatewayHeadersPassesSecurity() throws Exception {
        mockMvc.perform(get("/api/v1/notification/protected")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_USER"))
                .andExpect(status().isOk());
    }

    @Test
    void roleGuardedEndpointWithoutGatewayHeadersReturnsUnauthorized() throws Exception {
        mockMvc.perform(get("/api/v1/notification/protected/admin"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("07"));
    }

    @Test
    void roleGuardedEndpointWithWrongRoleReturnsForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/notification/protected/admin")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_USER"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("06"));
    }

    @Test
    void roleGuardedEndpointWithAdminRoleReturnsOk() throws Exception {
        mockMvc.perform(get("/api/v1/notification/protected/admin")
                        .header(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET)
                        .header(GatewayHeaders.USER_ID, "user-1")
                        .header(GatewayHeaders.USER_ROLES, "ROLE_ADMIN"))
                .andExpect(status().isOk());
    }

    @Test
    void gatewaySecretIsStrippedOnErrorDispatch() throws Exception {
        assertGatewaySecretStripped(DispatcherType.ERROR);
    }

    @Test
    void gatewaySecretIsStrippedOnAsyncDispatch() throws Exception {
        assertGatewaySecretStripped(DispatcherType.ASYNC);
    }

    private void assertGatewaySecretStripped(DispatcherType dispatcherType) throws Exception {
        SecurityContextHolder.clearContext();
        GatewayHeaderAuthenticationFilter filter = new GatewayHeaderAuthenticationFilter(GATEWAY_SECRET);
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setDispatcherType(dispatcherType);
        request.addHeader(GatewayHeaders.GATEWAY_SECRET, GATEWAY_SECRET);
        request.addHeader(GatewayHeaders.USER_ID, "user-1");
        request.addHeader(GatewayHeaders.USER_ROLES, "ROLE_ADMIN");
        MockFilterChain filterChain = new MockFilterChain();

        filter.doFilter(request, new MockHttpServletResponse(), filterChain);

        HttpServletRequest chained = (HttpServletRequest) filterChain.getRequest();
        assertThat(chained).isNotNull();
        assertThat(chained.getHeader(GatewayHeaders.GATEWAY_SECRET)).isNull();
    }
}
