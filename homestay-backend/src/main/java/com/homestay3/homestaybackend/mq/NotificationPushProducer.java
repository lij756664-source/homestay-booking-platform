package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.dto.NotificationDTO;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "notification.push.mq-enabled", havingValue = "true", matchIfMissing = true)
public class NotificationPushProducer {

    private final KafkaMessagePublisher publisher;

    public void sendNotification(Long userId, NotificationDTO notification) {
        publisher.send(KafkaMessagingConfig.NOTIFICATION_PUSH, userId,
                new NotificationPushMessage(NotificationPushMessage.TYPE_NOTIFICATION, userId, notification, null));
    }

    public void sendUnreadCount(Long userId, long unreadCount) {
        publisher.send(KafkaMessagingConfig.NOTIFICATION_PUSH, userId,
                new NotificationPushMessage(NotificationPushMessage.TYPE_UNREAD_COUNT, userId, null, unreadCount));
    }
}
