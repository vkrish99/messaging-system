package com.example.messaging.adapter.in.kafka;

import com.example.messaging.adapter.dto.ChatMessageDto;
import com.example.messaging.domain.port.in.ProcessIncomingMessageUseCase;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Consumer;

/**
 * Optional Spring Cloud Stream functional binding. Enable by setting
 * spring.cloud.function.definition=chatMessageConsumer and disabling
 * the @KafkaListener consumer (remove/rename the annotation).
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class ChatStreamFunctions {

    private final ProcessIncomingMessageUseCase processor;

    @Bean
    public Consumer<ChatMessageDto> chatMessageConsumer() {
        return dto -> {
            log.debug("[SCS] Consuming id={} channel={}", dto.getId(), dto.getChannelId());
            processor.handle(dto.toDomain());
        };
    }
}
