package com.example.kafka.producer;

import com.example.kafka.model.Order;
import com.example.kafka.lib.producer.KafkaTemplateProducerService;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class OrderProducerService extends KafkaTemplateProducerService<Order> {

    public OrderProducerService(KafkaTemplate<String, Order> kafkaTemplate) {
        super(kafkaTemplate, "orders");
    }

    @Override
    protected String keyFor(Order order) {
        return order.getOrderId();
    }

    @Override
    protected Order ensureId(Order order) {
        if (order.getOrderId() == null || order.getOrderId().isBlank()) {
            order.setOrderId(UUID.randomUUID().toString());
        }
        return order;
    }
}
