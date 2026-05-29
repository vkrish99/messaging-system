package com.example.messaging.application.service;

import com.example.messaging.domain.model.ChatMessage;
import com.example.messaging.domain.port.in.ProcessIncomingMessageUseCase;
import com.example.messaging.domain.port.in.SendMessageUseCase;
import com.example.messaging.domain.port.out.MessageBroadcastPort;
import com.example.messaging.domain.port.out.MessagePublisherPort;
import com.example.messaging.domain.port.out.MessageRepositoryPort;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class MessageService implements SendMessageUseCase, ProcessIncomingMessageUseCase {

    private final MessagePublisherPort publisher;
    private final MessageRepositoryPort repository;
    private final MessageBroadcastPort broadcaster;

    /**
     * Path 1: WebSocket -> Kafka
     * We intentionally DO NOT persist here. The WebSocket request returns as soon as the
     * message is durably committed to Kafka (acks=all + idempotent producer).
     */
    @Override
    public void send(ChatMessage incoming) {
        ChatMessage stamped = incoming.toBuilder()
                .id(incoming.getId() != null ? incoming.getId() : UUID.randomUUID())
                .sentAt(incoming.getSentAt() != null ? incoming.getSentAt() : Instant.now())
                .build();
        log.debug("Publishing message id={} channel={}", stamped.getId(), stamped.getChannelId());
        publisher.publish(stamped);
    }

    /**
     * Path 2: Kafka -> DB -> WebSocket fan-out
     * Transactional: DB write is committed before we broadcast. If the broadcast fails,
     * the message is still persisted, and the Kafka offset is only committed after this
     * method returns successfully (MANUAL_IMMEDIATE ack in the adapter).
     */
    @Override
    @Transactional
    public void handle(ChatMessage message) {
        ChatMessage persisted = repository.save(message);
        broadcaster.broadcast(persisted);
    }
}
