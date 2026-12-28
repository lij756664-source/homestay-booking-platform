package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.config.MetricsConfig;
import com.homestay3.homestaybackend.dto.NotificationCreateCommand;
import com.homestay3.homestaybackend.entity.Order;
import com.homestay3.homestaybackend.model.OrderStatus;
import com.homestay3.homestaybackend.model.notification.OrderNotificationEventType;
import com.homestay3.homestaybackend.repository.OrderRepository;
import com.homestay3.homestaybackend.service.NotificationService;
import com.homestay3.homestaybackend.service.OrderService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;

@Component
@RequiredArgsConstructor
@Slf4j
@ConditionalOnProperty(name = "order.timeout.mq-enabled", havingValue = "true", matchIfMissing = true)
public class OrderTimeoutConsumer {

    private final OrderRepository orderRepository;
    private final OrderService orderService;
    private final NotificationService notificationService;

    @Autowired
    private MeterRegistry meterRegistry;

    @KafkaListener(topics = KafkaMessagingConfig.ORDER_TIMEOUT, groupId = "homestay-order-timeout",
            containerFactory = "orderTimeoutKafkaListenerContainerFactory")
    public void onMessage(OrderTimeoutMessage message, Acknowledgment acknowledgment) {
        if (message == null || message.getOrderId() == null || message.getOrderStatus() == null
                || message.getExpireAt() == null) {
            log.warn("收到无效的订单超时消息");
            acknowledgment.acknowledge();
            return;
        }
        String reason = switch (message.getOrderStatus()) {
            case "PENDING" -> "系统自动取消：超时未确认（Kafka）";
            case "CONFIRMED" -> "系统自动取消：超时未支付（Kafka）";
            case "PAYMENT_PENDING" -> "系统自动取消：支付超时（Kafka）";
            default -> null;
        };
        if (reason == null) {
            acknowledgment.acknowledge();
            return;
        }

        Duration remaining = Duration.between(LocalDateTime.now(), message.getExpireAt());
        if (!remaining.isZero() && !remaining.isNegative()) {
            // 保留未到期消息的 offset。容器在等待期间继续 poll 保活。
            acknowledgment.nack(remaining);
            return;
        }

        Order order = orderRepository.findById(message.getOrderId()).orElse(null);
        if (order != null && message.getOrderStatus().equals(order.getStatus())) {
            orderService.systemCancelOrder(message.getOrderId(), OrderStatus.CANCELLED_SYSTEM.name(), reason);
            sendOrderNotification(order);
            MetricsConfig.increment(meterRegistry, "homestay.mq.consumed", "scenario", "order.timeout");
        }
        acknowledgment.acknowledge();
    }

    private void sendOrderNotification(Order order) {
        try {
            notificationService.createNotification(NotificationCreateCommand.orderEvent(
                    order.getGuest().getId(), null, OrderNotificationEventType.ORDER_STATUS_CHANGED,
                    order.getId().toString(), "您的订单 " + order.getOrderNumber() + " 因超时已被系统自动取消"));
        } catch (Exception error) {
            log.error("发送订单超时通知失败: orderId={}", order.getId(), error);
        }
    }
}
