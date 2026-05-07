package com.rabbitmq;

import com.rabbitmq.model.OrderMessage;
import com.rabbitmq.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.util.Map;

@SpringBootApplication
@RequiredArgsConstructor
public class RabbitmqApplication {

    public static void main(String[] args) {
        SpringApplication.run(RabbitmqApplication.class, args);
    }

    @Bean
    CommandLineRunner test(OrderProducer producer) {
        return args -> {
            //Direct Exchange
            producer.send(new OrderMessage(1L, "user-42", "Laptop", 4999.0));
            producer.send(new OrderMessage(2L, "user-07", "Telefon", 2499.0));
            producer.send(new OrderMessage(3L, "user-42", "Mouse", 299.0));


            Thread.sleep(500);

            //All- Fanout Exchange — 3 alıcı aynı anda
            producer.sendToAll(new OrderMessage(2L, "user-09", "Telefon", 2499.0));



            Thread.sleep(500);

            //Topic Exchange
            // order.* pattern'ı -> sadece BİLDİRİM dinler
            producer.sendWithTopic("order.created",
                    new OrderMessage(1L, "user-42", "Laptop", 4999.0));

            // order.* ve order.cancelled -> BİLDİRİM + STOK dinler
            producer.sendWithTopic("order.cancelled",
                    new OrderMessage(2L, "user-42", "Laptop", 4999.0));

            // payment.* -> sadece MUHASEBE dinler
            producer.sendWithTopic("payment.success",
                    new OrderMessage(3L, "user-07", "Telefon", 2499.0));

            // #.error -> sadece LOG dinler
            producer.sendWithTopic("payment.error",
                    new OrderMessage(4L, "user-99", "Mouse", 299.0));



            Thread.sleep(500);

            //Headers Exchange

            // TR siparişi -> region=TR ve type=order -> headers.tr eşleşir
            producer.sendWithHeaders(
                    new OrderMessage(1L, "user-42", "Laptop", 4999.0),
                    Map.of("region", "TR", "type", "order")
            );

            // EU siparişi -> region=EU -> headers.eu eşleşir
            producer.sendWithHeaders(
                    new OrderMessage(2L, "user-07", "Telefon", 2499.0),
                    Map.of("region", "EU", "type", "order")
            );

            // Hiçbiriyle eşleşmiyor -> hiçbir Queue'ya gitmiyor
            producer.sendWithHeaders(
                    new OrderMessage(3L, "user-99", "Mouse", 299.0),
                    Map.of("region", "US", "type", "order")
            );
        };
    }
}
