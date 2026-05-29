package com.example.messaging.domain.port.out;

import com.example.messaging.domain.model.ChatMessage;

import java.util.List;

/**
 * Outbound port: durable persistence for chat messages.
 */
public interface MessageRepositoryPort {
    ChatMessage save(ChatMessage message);
    List<ChatMessage> findRecentByChannel(String channelId, int limit);
}
