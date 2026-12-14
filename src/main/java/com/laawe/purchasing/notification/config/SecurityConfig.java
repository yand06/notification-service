package com.laawe.purchasing.notification.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.laawe.purchasing.common.constant.ResponseCode;
import com.laawe.purchasing.common.response.GenericApiResponse;
import com.laawe.purchasing.common.security.GatewayHeaderAuthenticationFilter;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

import static com.laawe.purchasing.notification.constant.AppConstant.BASE_API_URL;
import static com.laawe.purchasing.notification.constant.AppConstant.HEALTH_API;
import static com.laawe.purchasing.notification.constant.AppConstant.WEBSOCKET_PATH;

@Configuration
@EnableWebSecurity
@EnableMethodSecurity
@RequiredArgsConstructor
public class SecurityConfig {

    private final ObjectMapper objectMapper;

    @Bean
    public AuthenticationEntryPoint authEntryPoint() {
        return (request, response, authException) -> {
            response.setStatus(ResponseCode.UNAUTHORIZED.getHttpStatus().value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            objectMapper.writeValue(response.getOutputStream(), GenericApiResponse.error(ResponseCode.UNAUTHORIZED));
        };
    }

    @Bean
    public AccessDeniedHandler accessDeniedHandler() {
        return (request, response, accessDeniedException) -> {
            response.setStatus(ResponseCode.FORBIDDEN.getHttpStatus().value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            objectMapper.writeValue(response.getOutputStream(), GenericApiResponse.error(ResponseCode.FORBIDDEN));
        };
    }

    @Bean
    public SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            @Value("${gateway.shared-secret}") String gatewaySharedSecret
    ) throws Exception {
        http
                .csrf(AbstractHttpConfigurer::disable)
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(
                                "/actuator/health/**",
                                "/actuator/prometheus",
                                "/swagger-ui.html",
                                "/swagger-ui/**",
                                "/v3/api-docs/**",
                                "/webjars/**"
                        ).permitAll()
                        .requestMatchers(BASE_API_URL + HEALTH_API).permitAll()
                        // A browser WebSocket upgrade cannot carry the gateway identity headers,
                        // so servlet security permits the path; WebSocketConfig authenticates
                        // the handshake with a single-use ticket before a session is established.
                        .requestMatchers(WEBSOCKET_PATH).permitAll()
                        .anyRequest().authenticated()
                )
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint(authEntryPoint())
                        .accessDeniedHandler(accessDeniedHandler())
                )
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .addFilterBefore(
                        new GatewayHeaderAuthenticationFilter(gatewaySharedSecret),
                        UsernamePasswordAuthenticationFilter.class
                );

        return http.build();
    }
}
