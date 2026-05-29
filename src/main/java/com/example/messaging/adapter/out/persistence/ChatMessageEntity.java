package com.example.messaging.adapter.out.persistence;

import com.example.messaging.domain.model.ChatMessage;
import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "chat_messages", indexes = {
        @Index(name = "idx_chat_channel_sentat", columnList = "channelId,sentAt")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ChatMessageEntity {

    @Id
    @Column(nullable = false, updatable = false)
    private UUID id;

    @Column(nullable = false, length = 64)
    private String channelId;

    @Column(nullable = false, length = 64)
    private String senderId;

    @Column(nullable = false, length = 4000)
    private String content;

    @Column(nullable = false)
    private Instant sentAt;

    @Version
    private Long version;

    public static ChatMessageEntity fromDomain(ChatMessage m) {
        return ChatMessageEntity.builder()
                .id(m.getId())
                .channelId(m.getChannelId())
                .senderId(m.getSenderId())
                .content(m.getContent())
                .sentAt(m.getSentAt())
                .build();
    }

    public ChatMessage toDomain() {
        return ChatMessage.builder()
                .id(id)
                .channelId(channelId)
                .senderId(senderId)
                .content(content)
                .sentAt(sentAt)
                .build();
    }
}
