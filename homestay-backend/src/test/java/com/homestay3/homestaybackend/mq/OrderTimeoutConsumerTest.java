package com.homestay3.homestaybackend.mq;

import com.homestay3.homestaybackend.entity.Order;
import com.homestay3.homestaybackend.entity.User;
import com.homestay3.homestaybackend.model.OrderStatus;
import com.homestay3.homestaybackend.repository.OrderRepository;
import com.homestay3.homestaybackend.service.NotificationService;
import com.homestay3.homestaybackend.service.OrderService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderTimeoutConsumerTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OrderService orderService;
    @Mock private NotificationService notificationService;
    @Mock private Acknowledgment acknowledgment;
    @InjectMocks private OrderTimeoutConsumer consumer;

    @ParameterizedTest
    @ValueSource(strings = {"PENDING", "CONFIRMED", "PAYMENT_PENDING"})
    void dueMessageWithMatchingStatusCancelsAndAcknowledges(String status) {
        User guest = new User();
        guest.setId(2L);
        Order order = Order.builder().id(1L).orderNumber("HS1").status(status).guest(guest).build();
        when(orderRepository.findById(1L)).thenReturn(Optional.of(order));

        consumer.onMessage(dueMessage(status), acknowledgment);

        verify(orderService).systemCancelOrder(eq(1L), eq(OrderStatus.CANCELLED_SYSTEM.name()), anyString());
        verify(notificationService).createNotification(any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void futureMessageIsLeftUncommitted() {
        consumer.onMessage(new OrderTimeoutMessage(1L, "PENDING", LocalDateTime.now().plusMinutes(5)), acknowledgment);

        verify(acknowledgment).nack(argThat(delay -> delay.compareTo(Duration.ofMinutes(4)) > 0));
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(orderRepository, orderService);
    }

    @Test
    void paidOrderIsAcknowledgedWithoutCancellation() {
        when(orderRepository.findById(1L)).thenReturn(Optional.of(Order.builder().id(1L).status("PAID").build()));

        consumer.onMessage(dueMessage("PAYMENT_PENDING"), acknowledgment);

        verifyNoInteractions(orderService, notificationService);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void missingOrderIsAcknowledgedWithoutCancellation() {
        when(orderRepository.findById(1L)).thenReturn(Optional.empty());

        consumer.onMessage(dueMessage("PENDING"), acknowledgment);

        verifyNoInteractions(orderService, notificationService);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void invalidMessageIsAcknowledgedWithoutQueries() {
        consumer.onMessage(null, acknowledgment);

        verifyNoInteractions(orderRepository, orderService);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void failureLeavesTheOffsetForKafkaErrorHandling() {
        when(orderRepository.findById(1L)).thenThrow(new IllegalStateException("database unavailable"));

        assertThrows(IllegalStateException.class, () -> consumer.onMessage(dueMessage("PENDING"), acknowledgment));

        verifyNoInteractions(acknowledgment);
    }

    private OrderTimeoutMessage dueMessage(String status) {
        return new OrderTimeoutMessage(1L, status, LocalDateTime.now().minusSeconds(1));
    }
}
