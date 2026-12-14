package com.laawe.purchasing.notification.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ProtectedTestController {

    @GetMapping("/api/v1/notification/protected")
    public ResponseEntity<String> protectedEndpoint() {
        return ResponseEntity.ok("ok");
    }

    @GetMapping("/api/v1/notification/protected/admin")
    @PreAuthorize("hasRole('ADMIN')")
    public ResponseEntity<String> adminOnlyEndpoint() {
        return ResponseEntity.ok("ok");
    }
}
