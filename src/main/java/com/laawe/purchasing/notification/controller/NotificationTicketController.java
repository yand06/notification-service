package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.response.GenericApiResponse;
import com.laawe.purchasing.notification.service.WebSocketTicketService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.laawe.purchasing.notification.constant.AppConstant.BASE_API_URL;
import static com.laawe.purchasing.notification.constant.AppConstant.TICKET_API;

@RestController
@RequestMapping(BASE_API_URL)
@RequiredArgsConstructor
@Tag(name = "Notification Tickets", description = "One-time WebSocket handshake tickets")
public class NotificationTicketController {

    private final WebSocketTicketService webSocketTicketService;

    @PostMapping(TICKET_API)
    @Operation(
            summary = "Issue a one-time WebSocket ticket",
            description = "Return a single-use ticket for the authenticated user. "
                    + "Use it as the 'ticket' query parameter of the /ws/notifications handshake.")
    public ResponseEntity<GenericApiResponse<TicketResponse>> issueTicket(Authentication authentication) {
        WebSocketTicketService.IssuedTicket issued = webSocketTicketService.issueTicket(authentication.getName());
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(GenericApiResponse.success(
                        new TicketResponse(issued.ticket(), issued.expiresInSeconds())));
    }

    public record TicketResponse(String ticket, long expiresInSeconds) {
    }
}
