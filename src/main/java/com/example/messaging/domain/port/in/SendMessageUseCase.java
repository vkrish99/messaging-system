package com.example.messaging.domain.port.in;

import com.example.messaging.domain.model.ChatMessage;

/**
 * Inbound port: triggered by a WebSocket (or REST) adapter when a user sends a message.
 * The implementation publishes the message to Kafka; it does NOT persist synchronously.
 */
public interface SendMessageUseCase {
    void send(ChatMessage message);
}
