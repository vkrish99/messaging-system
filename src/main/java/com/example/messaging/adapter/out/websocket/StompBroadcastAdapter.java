package com.example.messaging.adapter.out.websocket;

import com.example.messaging.adapter.dto.ChatMessageDto;
import com.example.messaging.domain.model.ChatMessage;
import com.example.messaging.domain.port.out.MessageBroadcastPort;
import lombok.RequiredArgsConstructor;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

/**
 * Fans a persisted message out to every WebSocket subscriber of the channel.
 * Note: clients on OTHER backend instances also receive the broadcast, because
 * every instance consumes the same Kafka partitions its consumer group is assigned.
 */
@Component
@RequiredArgsConstructor
public class StompBroadcastAdapter implements MessageBroadcastPort {

    private final SimpMessagingTemplate simp;

    @Override
    public void broadcast(ChatMessage message) {
        simp.convertAndSend(
                "/topic/chat/" + message.getChannelId(),
                ChatMessageDto.fromDomain(message)
        );
    }
}
