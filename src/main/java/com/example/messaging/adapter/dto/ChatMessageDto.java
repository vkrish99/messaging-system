package com.example.messaging.adapter.dto;

import com.example.messaging.domain.model.ChatMessage;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ChatMessageDto {
    private UUID id;
    @NotBlank private String channelId;
    @NotBlank private String senderId;
    @NotBlank private String content;
    private Instant sentAt;

    public ChatMessage toDomain() {
        return ChatMessage.builder()
                .id(id)
                .channelId(channelId)
                .senderId(senderId)
                .content(content)
                .sentAt(sentAt)
                .build();
    }

    public static ChatMessageDto fromDomain(ChatMessage m) {
        return ChatMessageDto.builder()
                .id(m.getId())
                .channelId(m.getChannelId())
                .senderId(m.getSenderId())
                .content(m.getContent())
                .sentAt(m.getSentAt())
                .build();
    }
}
