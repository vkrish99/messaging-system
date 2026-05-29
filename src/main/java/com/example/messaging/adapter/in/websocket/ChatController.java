package com.example.messaging.adapter.in.websocket;

import com.example.messaging.adapter.dto.ChatMessageDto;
import com.example.messaging.domain.port.in.SendMessageUseCase;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.handler.annotation.DestinationVariable;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Controller;

import java.security.Principal;

/**
 * Inbound WebSocket/STOMP adapter.
 * Clients SEND to /app/chat/{channelId} and SUBSCRIBE to /topic/chat/{channelId}.
 */
@Slf4j
@Controller
@RequiredArgsConstructor
public class ChatController {

    private final SendMessageUseCase sendMessage;

    @MessageMapping("/chat/{channelId}")
    public void onMessage(@DestinationVariable String channelId,
                          @Valid @Payload ChatMessageDto payload,
                          Principal principal) {
        // Trust authenticated principal, not client-supplied senderId.
        payload.setChannelId(channelId);
        payload.setSenderId(principal.getName());
        log.debug("Inbound WS message from {} -> channel {}", principal.getName(), channelId);
        sendMessage.send(payload.toDomain());
    }
}
