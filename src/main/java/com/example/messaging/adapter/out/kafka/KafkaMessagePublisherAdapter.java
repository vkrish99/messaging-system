package com.example.messaging.adapter.out.kafka;

import com.example.messaging.adapter.dto.ChatMessageDto;
import com.example.messaging.domain.model.ChatMessage;
import com.example.messaging.domain.port.out.MessagePublisherPort;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Outbound Kafka producer. Keys on channelId so every message for a given channel
 * lands on the same partition -> strict per-channel ordering even under horizontal scaling.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaMessagePublisherAdapter implements MessagePublisherPort {

    private final KafkaTemplate<String, ChatMessageDto> kafkaTemplate;

    @Value("${app.kafka.topics.chat-messages}")
    private String topic;

    @Override
    public void publish(ChatMessage message) {
        ChatMessageDto dto = ChatMessageDto.fromDomain(message);
        kafkaTemplate.send(topic, message.getChannelId(), dto)
                .whenComplete((res, ex) -> {
                    if (ex != null) {
                        log.error("Kafka publish failed id={}", message.getId(), ex);
                    } else {
                        log.debug("Kafka publish ok id={} partition={} offset={}",
                                message.getId(),
                                res.getRecordMetadata().partition(),
                                res.getRecordMetadata().offset());
                    }
                });
    }
}
