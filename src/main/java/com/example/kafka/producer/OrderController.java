package com.example.kafka.producer;

import com.example.kafka.lib.producer.KafkaProducerService;
import com.example.kafka.model.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final KafkaProducerService<Order> producerService;

    public OrderController(KafkaProducerService<Order> producerService) {
        this.producerService = producerService;
    }

    @PostMapping
    public ResponseEntity<Order> placeOrder(@RequestBody Order order) {
        return ResponseEntity.ok(producerService.send(order));
    }

    // Returns Kafka ack metadata (partition + offset) once the broker confirms
    @PostMapping("/async")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> placeOrderAsync(@RequestBody Order order) {
        return producerService.sendAsync(order)
                .thenApply(result -> ResponseEntity.ok(Map.of(
                        "orderId", order.getOrderId(),
                        "partition", result.getRecordMetadata().partition(),
                        "offset", result.getRecordMetadata().offset()
                )));
    }

    @PostMapping("/batch")
    public ResponseEntity<List<Order>> placeOrderBatch(@RequestBody List<Order> orders) {
        producerService.sendBatch(orders);
        return ResponseEntity.ok(orders);
    }
}
