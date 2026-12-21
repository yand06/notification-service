package com.laawe.purchasing.notification.controller;

import com.laawe.purchasing.common.exception.BusinessException;
import com.laawe.purchasing.common.response.GenericApiResponse;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService.DlqRecordView;
import com.laawe.purchasing.notification.service.kafka.DlqReplayService.DlqReplayView;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import static com.laawe.purchasing.notification.constant.AppConstant.BASE_API_URL;
import static com.laawe.purchasing.notification.constant.AppConstant.DLQ_API;
import static com.laawe.purchasing.notification.constant.AppConstant.DLQ_REPLAY_API;

@RestController
@RequestMapping(BASE_API_URL + DLQ_API)
@RequiredArgsConstructor
@Tag(name = "Notification Dead Letter Queue", description = "Inspect and replay system-notifications-dlt records")
public class NotificationDlqController {

    private final DlqReplayService dlqReplayService;

    @GetMapping
    @PreAuthorize("hasAnyRole('ADMIN', 'SUPERUSER')")
    @Operation(
            summary = "Inspect dead-letter records",
            description = "Return up to 100 oldest dead-letter records with parse status, "
                    + "notificationIdf and the kafka_dlt exception message.")
    public ResponseEntity<GenericApiResponse<List<DlqRecordView>>> inspect(
            @RequestParam(name = "limit", defaultValue = "20") int limit) {
        try {
            return ResponseEntity.ok(GenericApiResponse.success(dlqReplayService.inspect(limit)));
        } catch (BusinessException ex) {
            return errorResponse(ex);
        }
    }

    @PostMapping(DLQ_REPLAY_API)
    @PreAuthorize("hasAnyRole('ADMIN', 'SUPERUSER')")
    @Operation(
            summary = "Replay one dead-letter record",
            description = "Republish the record at partition/offset to the main notification topic, "
                    + "preserving key, value and non-kafka_dlt headers.")
    public ResponseEntity<GenericApiResponse<DlqReplayView>> replay(
            @RequestParam("partition") int partition,
            @RequestParam("offset") long offset) {
        try {
            return ResponseEntity.ok(GenericApiResponse.success(dlqReplayService.replay(partition, offset)));
        } catch (BusinessException ex) {
            return errorResponse(ex);
        }
    }

    /**
     * GlobalExceptionHandler drops BusinessException's custom message, so the controller rebuilds
     * the body itself to keep operator-facing hints like "fix the producer" visible.
     */
    private static <T> ResponseEntity<GenericApiResponse<T>> errorResponse(BusinessException ex) {
        return ResponseEntity
                .status(ex.getResponseCode().getHttpStatus())
                .body(GenericApiResponse.<T>error(ex.getResponseCode())
                        .setMessage(ex.getMessage()));
    }
}
