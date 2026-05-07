package com.rabbitmq.producer;

import com.rabbitmq.config.RabbitMQConfig;
import com.rabbitmq.model.OrderMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final RabbitTemplate rabbitTemplate;

    public void send(OrderMessage message) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.EXCHANGE,
                RabbitMQConfig.ROUTING_KEY,
                message
        );
        log.info("[PRODUCER] Gönderildi -> orderId={} product={}",
                message.orderId(), message.product());
    }




    public void sendToAll(OrderMessage message) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.FANOUT_EXCHANGE,
                "",       // Fanout'ta routing key boş  zaten herkese gidiyor
                message
        );
        log.info("[PRODUCER] Fanout gönderildi -> orderId={}", message.orderId());
    }





    public void sendWithTopic(String routingKey, OrderMessage message) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.TOPIC_EXCHANGE,
                routingKey,
                message
        );
        log.info("[PRODUCER] Topic gönderildi → key={} orderId={}",
                routingKey, message.orderId());
    }


    public void sendWithHeaders(OrderMessage message, Map<String, Object> headers) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.HEADERS_EXCHANGE,
                "",      // routing key önemsiz
                message,
                m -> {   // mesaja header ekle
                    headers.forEach((k, v) -> m.getMessageProperties().setHeader(k, v));
                    return m;
                }
        );
        log.info("[PRODUCER] Headers gönderildi → headers={} orderId={}",
                headers, message.orderId());
    }
}
