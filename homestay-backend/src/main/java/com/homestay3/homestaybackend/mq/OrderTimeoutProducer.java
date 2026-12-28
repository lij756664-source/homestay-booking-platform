package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "order.timeout.mq-enabled", havingValue = "true", matchIfMissing = true)
public class OrderTimeoutProducer {

    private final KafkaMessagePublisher publisher;

    public void sendDelayMessage(OrderTimeoutMessage message) {
        publisher.send(KafkaMessagingConfig.ORDER_TIMEOUT, message.getOrderId(), message);
    }
}
