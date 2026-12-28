package com.homestay3.homestaybackend.mq;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@Profile("!test")
@RequiredArgsConstructor
@Slf4j
class KafkaMessagePublisher {

    private final KafkaTemplate<Object, Object> kafkaTemplate;

    void send(String topic, Long id, Object message) {
        String key = id.toString();
        try {
            kafkaTemplate.send(topic, key, message).whenComplete((result, error) -> {
                if (error != null) {
                    log.error("Kafka 消息发送失败: topic={}, key={}", topic, key, error);
                }
            });
        } catch (RuntimeException error) {
            log.error("Kafka 消息发送失败: topic={}, key={}", topic, key, error);
        }
    }
}
