package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.dto.NotificationDTO;
import com.homestay3.homestaybackend.service.WebSocketNotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class NotificationPushConsumerTest {

    private final WebSocketNotificationService service = mock(WebSocketNotificationService.class);
    private final NotificationPushConsumer consumer = new NotificationPushConsumer(service);

    @Test
    void pushesNotification() {
        NotificationDTO notification = new NotificationDTO();
        consumer.onMessage(record(new NotificationPushMessage(
                NotificationPushMessage.TYPE_NOTIFICATION, 5L, notification, null)));

        verify(service).sendNotificationToUser(5L, notification);
    }

    @Test
    void pushesUnreadCount() {
        consumer.onMessage(record(new NotificationPushMessage(
                NotificationPushMessage.TYPE_UNREAD_COUNT, 5L, null, 3L)));

        verify(service).sendUnreadCountToUser(5L, 3L);
    }

    @Test
    void ignoresNotificationWithoutPayload() {
        consumer.onMessage(record(new NotificationPushMessage(
                NotificationPushMessage.TYPE_NOTIFICATION, 5L, null, null)));

        verifyNoInteractions(service);
    }

    @Test
    void forwardsPushFailureToKafkaRetryHandling() {
        doThrow(new IllegalStateException("temporary failure")).when(service).sendUnreadCountToUser(5L, 3L);
        var message = new NotificationPushMessage(NotificationPushMessage.TYPE_UNREAD_COUNT, 5L, null, 3L);

        assertThrows(IllegalStateException.class, () -> consumer.onMessage(record(message)));
    }

    private ConsumerRecord<String, NotificationPushMessage> record(NotificationPushMessage message) {
        return new ConsumerRecord<>(KafkaMessagingConfig.NOTIFICATION_PUSH, 0, 0L, "5", message);
    }
}
