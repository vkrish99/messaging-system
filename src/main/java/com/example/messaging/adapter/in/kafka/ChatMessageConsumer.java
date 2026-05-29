package com.example.messaging.adapter.in.kafka;

import com.example.messaging.adapter.dto.ChatMessageDto;
import com.example.messaging.domain.port.in.ProcessIncomingMessageUseCase;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Inbound Kafka adapter. Persists via use case then acks the offset.
 *
 * Ordering is preserved by partition (producer keys on channelId), and concurrency
 * on the listener container is safe because each partition is assigned to a single
 * consumer thread within the group.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ChatMessageConsumer {

    private final ProcessIncomingMessageUseCase processor;

    @KafkaListener(
            topics = "${app.kafka.topics.chat-messages}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(@Payload ChatMessageDto payload,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        Acknowledgment ack) {
        try {
            log.debug("Consuming partition={} offset={} id={}", partition, offset, payload.getId());
            processor.handle(payload.toDomain());
            ack.acknowledge();
        } catch (RuntimeException e) {
            // Let Kafka's DefaultErrorHandler drive retry / DLT.
            log.error("Failed to process message id={} partition={} offset={}",
                    payload.getId(), partition, offset, e);
            throw e;
        }
    }
}
