package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.config.MetricsConfig;
import com.homestay3.homestaybackend.service.CouponBatchIssueService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
@ConditionalOnProperty(name = "coupon.batch.mq-enabled", havingValue = "true", matchIfMissing = true)
public class CouponBatchConsumer {

    private final CouponBatchIssueService couponBatchIssueService;

    @Autowired
    private MeterRegistry meterRegistry;

    @RetryableTopic(kafkaTemplate = "kafkaTemplate", attempts = "4",
            backoff = @Backoff(delayExpression = "${homestay.kafka.retry-delay-ms:60000}"),
            numPartitions = "3", replicationFactor = "1")
    @KafkaListener(topics = KafkaMessagingConfig.COUPON_BATCH, groupId = "homestay-coupon-batch")
    public void onMessage(ConsumerRecord<String, CouponBatchMessage> record) {
        CouponBatchMessage message = record.value();
        if (message == null || message.getTaskId() == null) {
            log.warn("收到无效的批量发券消息");
            return;
        }

        if (!KafkaMessagingConfig.COUPON_BATCH.equals(record.topic())) {
            MetricsConfig.increment(meterRegistry, "homestay.mq.retried", "scenario", "coupon.batch");
        }
        couponBatchIssueService.executeBatchTask(message.getTaskId());
        MetricsConfig.increment(meterRegistry, "homestay.mq.consumed", "scenario", "coupon.batch");
    }
}
