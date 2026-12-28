package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.service.CouponBatchIssueService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class CouponBatchConsumerTest {

    private final CouponBatchIssueService service = mock(CouponBatchIssueService.class);
    private final CouponBatchConsumer consumer = new CouponBatchConsumer(service);

    @Test
    void executesExistingTaskById() {
        consumer.onMessage(record(new CouponBatchMessage(42L)));

        verify(service).executeBatchTask(42L);
    }

    @Test
    void ignoresMissingTaskId() {
        consumer.onMessage(record(new CouponBatchMessage(null)));

        verifyNoInteractions(service);
    }

    @Test
    void forwardsFailureToKafkaRetryHandling() {
        doThrow(new IllegalStateException("temporary failure")).when(service).executeBatchTask(42L);

        assertThrows(IllegalStateException.class, () -> consumer.onMessage(record(new CouponBatchMessage(42L))));
    }

    private ConsumerRecord<String, CouponBatchMessage> record(CouponBatchMessage message) {
        return new ConsumerRecord<>(KafkaMessagingConfig.COUPON_BATCH, 0, 0L, "42", message);
    }
}
