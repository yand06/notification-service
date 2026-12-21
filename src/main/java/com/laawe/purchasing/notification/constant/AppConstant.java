package com.laawe.purchasing.notification.constant;

public class AppConstant {

    public static final String SERVICE_NAME = "NOTIFICATION-SERVICE";
    public static final String BASE_API_URL = "/api/v1/notification";
    public static final String HEALTH_API = "/health";
    public static final String TICKET_API = "/tickets";
    public static final String DLQ_API = "/dlq";
    public static final String DLQ_REPLAY_API = "/replay";
    public static final String WEBSOCKET_PATH = "/ws/notifications";

    public static final String CONSUME_TOPIC_PROPERTY = "notification-topic.consume-topic";
    public static final String DEAD_LETTER_TOPIC_PROPERTY = "notification-topic.dead-letter-topic";

    public static final String NOTIFICATION_TYPE_PURCHASE_ORDER_SUBMITTED = "PURCHASE_ORDER_SUBMITTED";
    public static final String NOTIFICATION_TYPE_PURCHASE_ORDER_APPROVED = "PURCHASE_ORDER_APPROVED";
    public static final String NOTIFICATION_TYPE_PURCHASE_ORDER_REJECTED = "PURCHASE_ORDER_REJECTED";
    public static final String NOTIFICATION_TYPE_PURCHASE_ORDER_COMPLETED = "PURCHASE_ORDER_COMPLETED";
    public static final String NOTIFICATION_TYPE_PURCHASE_ORDER_CANCELLED = "PURCHASE_ORDER_CANCELLED";
}
