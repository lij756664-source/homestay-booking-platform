package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.config.MetricsConfig;
import com.homestay3.homestaybackend.service.WebSocketNotificationService;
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
@ConditionalOnProperty(name = "notification.push.mq-enabled", havingValue = "true", matchIfMissing = true)
public class NotificationPushConsumer {

    private final WebSocketNotificationService webSocketNotificationService;

    @Autowired
    private MeterRegistry meterRegistry;

    @RetryableTopic(kafkaTemplate = "kafkaTemplate", attempts = "4",
            backoff = @Backoff(delayExpression = "${homestay.kafka.retry-delay-ms:60000}"),
            numPartitions = "3", replicationFactor = "1")
    @KafkaListener(topics = KafkaMessagingConfig.NOTIFICATION_PUSH, groupId = "homestay-notification-push")
    public void onMessage(ConsumerRecord<String, NotificationPushMessage> record) {
        NotificationPushMessage message = record.value();
        if (message == null || message.getUserId() == null) {
            log.warn("收到无效的通知推送消息");
            return;
        }

        if (!KafkaMessagingConfig.NOTIFICATION_PUSH.equals(record.topic())) {
            MetricsConfig.increment(meterRegistry, "homestay.mq.retried", "scenario", "notification.push");
        }

        if (NotificationPushMessage.TYPE_NOTIFICATION.equals(message.getType()) && message.getNotification() != null) {
            webSocketNotificationService.sendNotificationToUser(message.getUserId(), message.getNotification());
        } else if (NotificationPushMessage.TYPE_UNREAD_COUNT.equals(message.getType())) {
            webSocketNotificationService.sendUnreadCountToUser(
                    message.getUserId(), message.getUnreadCount() != null ? message.getUnreadCount() : 0L);
        } else {
            log.warn("收到无效的通知推送消息: userId={}, type={}", message.getUserId(), message.getType());
            return;
        }
        MetricsConfig.increment(meterRegistry, "homestay.mq.consumed", "scenario", "notification.push");
    }
}
