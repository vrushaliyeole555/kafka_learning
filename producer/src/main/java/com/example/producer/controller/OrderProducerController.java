package com.example.producer.controller;

import com.example.producer.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderProducerController {

    @Value("${app.topic.name}")
    private String topicName;

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public OrderProducerController(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public String sendOrder() {

        Order order = new Order();
        order.setOrderId("ORD-5");
        order.setItem("Laptop");

       kafkaTemplate.send(topicName, order.getOrderId(), order);


        return "Order Sent";
    }
}

