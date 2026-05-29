package com.example.messaging.domain.model;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Value;

import java.time.Instant;
import java.util.UUID;

@Value
@Builder(toBuilder = true)
@AllArgsConstructor(access = AccessLevel.PUBLIC)
public class ChatMessage {
    UUID id;
    String channelId;
    String senderId;
    String content;
    Instant sentAt;
}
