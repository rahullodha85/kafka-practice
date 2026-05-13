package com.example.kafka.consumer;

import com.example.kafka.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryConsumerService {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumerService.class);

    @KafkaListener(topics = "orders", groupId = "inventory-service")
    public void consume(Order order) {
        log.info("[Inventory] Deducting stock — product={} qty={} customer={}",
                order.getProduct(), order.getQuantity(), order.getCustomerId());
    }
}
