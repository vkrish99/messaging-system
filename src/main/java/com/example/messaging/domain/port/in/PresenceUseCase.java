package com.example.messaging.domain.port.in;

public interface PresenceUseCase {
    void userConnected(String userId);
    void userDisconnected(String userId);
    boolean isOnline(String userId);
}
