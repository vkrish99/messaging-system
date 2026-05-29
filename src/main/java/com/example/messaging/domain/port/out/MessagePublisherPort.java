package com.example.messaging.domain.port.out;

import com.example.messaging.domain.model.ChatMessage;

/**
 * Outbound port: publish a chat message to the event bus (Kafka).
 */
public interface MessagePublisherPort {
    void publish(ChatMessage message);
}
