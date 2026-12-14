package com.laawe.purchasing.notification.config;

import com.laawe.purchasing.common.constant.ResponseCode;
import com.laawe.purchasing.common.response.GenericApiResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SecurityExceptionHandler {

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<GenericApiResponse<Object>> handleAccessDenied(AccessDeniedException ex) {
        return ResponseEntity
                .status(ResponseCode.FORBIDDEN.getHttpStatus())
                .body(GenericApiResponse.error(ResponseCode.FORBIDDEN));
    }
}
