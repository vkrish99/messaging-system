package com.example.messaging.adapter.in.websocket;

import com.example.messaging.domain.port.in.PresenceUseCase;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.messaging.SessionConnectedEvent;
import org.springframework.web.socket.messaging.SessionDisconnectEvent;

import java.security.Principal;

@Slf4j
@Component
@RequiredArgsConstructor
public class WebSocketPresenceListener {

    private final PresenceUseCase presence;

    @EventListener
    public void onConnected(SessionConnectedEvent event) {
        String user = userOf(event.getUser(), StompHeaderAccessor.wrap(event.getMessage()));
        if (user != null) presence.userConnected(user);
    }

    @EventListener
    public void onDisconnected(SessionDisconnectEvent event) {
        String user = userOf(event.getUser(), StompHeaderAccessor.wrap(event.getMessage()));
        if (user != null) presence.userDisconnected(user);
    }

    private String userOf(Principal p, StompHeaderAccessor acc) {
        if (p != null) return p.getName();
        return acc.getUser() != null ? acc.getUser().getName() : null;
    }
}
