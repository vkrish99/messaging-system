package com.example.messaging.domain.port.out;

import com.example.messaging.domain.model.ChatMessage;

/**
 * Outbound port: fan-out a persisted message to subscribed WebSocket clients.
 */
public interface MessageBroadcastPort {
    void broadcast(ChatMessage message);
}
