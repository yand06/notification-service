package com.laawe.purchasing.notification.service;

import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class NotificationDedupService {

    private static final int MAX_ENTRIES = 1000;

    private final Map<UUID, Boolean> seen = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<UUID, Boolean> eldest) {
            return size() > MAX_ENTRIES;
        }
    });

    public boolean tryMarkProcessed(UUID notificationIdf) {
        if (notificationIdf == null) {
            return true;
        }
        synchronized (seen) {
            return seen.putIfAbsent(notificationIdf, Boolean.TRUE) == null;
        }
    }

    public void unmark(UUID notificationIdf) {
        if (notificationIdf == null) {
            return;
        }
        synchronized (seen) {
            seen.remove(notificationIdf);
        }
    }
}
