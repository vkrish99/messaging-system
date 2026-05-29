package com.example.messaging.adapter.out.persistence;

import com.example.messaging.domain.model.ChatMessage;
import com.example.messaging.domain.port.out.MessageRepositoryPort;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@RequiredArgsConstructor
public class MessageRepositoryAdapter implements MessageRepositoryPort {

    private final ChatMessageJpaRepository jpa;

    @Override
    public ChatMessage save(ChatMessage message) {
        ChatMessageEntity saved = jpa.save(ChatMessageEntity.fromDomain(message));
        return saved.toDomain();
    }

    @Override
    public List<ChatMessage> findRecentByChannel(String channelId, int limit) {
        return jpa.findByChannelIdOrderBySentAtDesc(channelId, PageRequest.of(0, limit))
                .stream()
                .map(ChatMessageEntity::toDomain)
                .toList();
    }
}
