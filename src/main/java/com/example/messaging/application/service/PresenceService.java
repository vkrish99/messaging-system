package com.example.messaging.application.service;

import com.example.messaging.domain.port.in.PresenceUseCase;
import com.example.messaging.domain.port.out.PresencePort;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class PresenceService implements PresenceUseCase {

    private final PresencePort presence;

    @Override
    public void userConnected(String userId) {
        log.info("User connected: {}", userId);
        presence.markOnline(userId);
    }

    @Override
    public void userDisconnected(String userId) {
        log.info("User disconnected: {}", userId);
        presence.markOffline(userId);
    }

    @Override
    public boolean isOnline(String userId) {
        return presence.isOnline(userId);
    }
}
