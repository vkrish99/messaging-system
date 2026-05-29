package com.example.messaging.domain.port.out;

import java.util.Set;

/**
 * Outbound port: tracks online/offline presence of users.
 */
public interface PresencePort {
    void markOnline(String userId);
    void markOffline(String userId);
    boolean isOnline(String userId);
    Set<String> onlineUsersIn(Set<String> userIds);
}
