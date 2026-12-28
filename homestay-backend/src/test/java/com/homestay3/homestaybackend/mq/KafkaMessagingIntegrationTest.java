package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.config.KafkaMessagingConfig;
import com.homestay3.homestaybackend.entity.Order;
import com.homestay3.homestaybackend.entity.User;
import com.homestay3.homestaybackend.repository.OrderRepository;
import com.homestay3.homestaybackend.service.CouponBatchIssueService;
import com.homestay3.homestaybackend.service.NotificationService;
import com.homestay3.homestaybackend.service.OrderService;
import com.homestay3.homestaybackend.service.WebSocketNotificationService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.mockito.Mockito.*;

@SpringJUnitConfig(classes = KafkaMessagingIntegrationTest.Config.class,
        initializers = ConfigDataApplicationContextInitializer.class)
@ActiveProfiles("kafka-test")
@TestPropertySource(properties = "homestay.kafka.retry-delay-ms=100")
@EmbeddedKafka(kraft = true, bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = "auto.create.topics.enable=false")
@DirtiesContext
class KafkaMessagingIntegrationTest {

    @Autowired private OrderTimeoutProducer orderProducer;
    @Autowired private CouponBatchProducer couponProducer;
    @Autowired private NotificationPushProducer notificationProducer;
    @Autowired private OrderRepository orderRepository;
    @Autowired private OrderService orderService;
    @Autowired private CouponBatchIssueService couponService;
    @Autowired private WebSocketNotificationService webSocketService;

    @Test
    void deliversAllThreeMessagesAndRetriesAFailedCouponTask() {
        User guest = new User();
        guest.setId(5L);
        when(orderRepository.findById(11L)).thenReturn(Optional.of(
                Order.builder().id(11L).orderNumber("HS11").status("PENDING").guest(guest).build()));
        doThrow(new IllegalStateException("temporary failure")).doNothing().when(couponService).executeBatchTask(42L);

        orderProducer.sendDelayMessage(new OrderTimeoutMessage(11L, "PENDING", LocalDateTime.now().plusSeconds(5)));
        couponProducer.sendTask(42L);
        notificationProducer.sendUnreadCount(5L, 3L);

        verify(orderService, after(1_000).never()).systemCancelOrder(anyLong(), anyString(), anyString());
        verify(couponService, timeout(15_000).times(2)).executeBatchTask(42L);
        verify(webSocketService, timeout(15_000)).sendUnreadCountToUser(5L, 3L);
        verify(orderService, timeout(15_000)).systemCancelOrder(eq(11L), eq("CANCELLED_SYSTEM"), anyString());
    }

    @TestConfiguration(proxyBeanMethods = false)
    @ImportAutoConfiguration(KafkaAutoConfiguration.class)
    @Import({KafkaMessagingConfig.class, KafkaMessagePublisher.class, OrderTimeoutProducer.class,
            OrderTimeoutConsumer.class, CouponBatchProducer.class, CouponBatchConsumer.class,
            NotificationPushProducer.class, NotificationPushConsumer.class})
    static class Config {
        @Bean OrderRepository orderRepository() { return mock(OrderRepository.class); }
        @Bean OrderService orderService() { return mock(OrderService.class); }
        @Bean NotificationService notificationService() { return mock(NotificationService.class); }
        @Bean CouponBatchIssueService couponService() { return mock(CouponBatchIssueService.class); }
        @Bean WebSocketNotificationService webSocketService() { return mock(WebSocketNotificationService.class); }
        @Bean MeterRegistry meterRegistry() { return new SimpleMeterRegistry(); }
    }
}
