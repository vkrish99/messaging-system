package com.example.messaging.domain.port.in;

import com.example.messaging.domain.model.ChatMessage;

/**
 * Inbound port: triggered by the Kafka consumer adapter.
 * Persists the message and then broadcasts it to subscribers.
 */
public interface ProcessIncomingMessageUseCase {
    void handle(ChatMessage message);
}
