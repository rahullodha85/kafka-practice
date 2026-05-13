package com.example.kafka.consumer;

import com.example.kafka.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class NotificationConsumerService {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumerService.class);

    @KafkaListener(topics = "orders", groupId = "notification-service")
    public void consume(Order order) {
        log.info("[Notify] Order confirmed — orderId={} customer={} total={}",
                order.getOrderId(), order.getCustomerId(), order.getTotalAmount());
    }
}
