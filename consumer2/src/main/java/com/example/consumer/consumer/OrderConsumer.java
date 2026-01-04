package com.example.consumer.consumer;

import com.example.consumer.model.Order;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(
            topics = "${app.topic.name}",
            groupId = "order-group-v3",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(Order order, Acknowledgment ack) {

        System.out.println("Consumed order: " + order.getOrderId());

        // Simulate failure
        if (order.getOrderId().endsWith("5")) {
            throw new RuntimeException("Processing failed");
        }

        ack.acknowledge(); // ✅ commit offset
    }
}
