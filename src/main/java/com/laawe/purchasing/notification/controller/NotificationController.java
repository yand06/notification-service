package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.response.GenericApiResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

import static com.laawe.purchasing.notification.constant.AppConstant.BASE_API_URL;
import static com.laawe.purchasing.notification.constant.AppConstant.HEALTH_API;
import static com.laawe.purchasing.notification.constant.AppConstant.SERVICE_NAME;

@RestController
@RequestMapping(BASE_API_URL)
@Tag(name = "Notifications", description = "Notification service endpoints")
public class NotificationController {

    @GetMapping(HEALTH_API)
    @Operation(summary = "Health check", description = "Return the notification service status.")
    public ResponseEntity<GenericApiResponse<Map<String, String>>> health() {
        return ResponseEntity.ok(GenericApiResponse.success(Map.of("service", SERVICE_NAME, "status", "UP")));
    }
}
