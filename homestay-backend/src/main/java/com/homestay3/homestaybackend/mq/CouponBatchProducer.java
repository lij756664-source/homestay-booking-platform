package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "coupon.batch.mq-enabled", havingValue = "true", matchIfMissing = true)
public class CouponBatchProducer {

    private final KafkaMessagePublisher publisher;

    public void sendTask(Long taskId) {
        publisher.send(KafkaMessagingConfig.COUPON_BATCH, taskId, new CouponBatchMessage(taskId));
    }
}
