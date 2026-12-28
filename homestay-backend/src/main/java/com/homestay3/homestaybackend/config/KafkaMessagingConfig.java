package com.homestay3.homestaybackend.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration(proxyBeanMethods = false)
public class KafkaMessagingConfig {

    public static final String ORDER_TIMEOUT = "homestay.order.timeout";
    public static final String COUPON_BATCH = "homestay.coupon.batch";
    public static final String NOTIFICATION_PUSH = "homestay.notification.push";

    @Bean
    @ConditionalOnProperty(name = "order.timeout.mq-enabled", havingValue = "true", matchIfMissing = true)
    NewTopic orderTimeoutTopic() {
        return TopicBuilder.name(ORDER_TIMEOUT).partitions(3).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "order.timeout.mq-enabled", havingValue = "true", matchIfMissing = true)
    ConcurrentKafkaListenerContainerFactory<Object, Object> orderTimeoutKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setPollTimeout(1000);
        return factory;
    }
}
