package com.rabbitmq.config;


import org.springframework.amqp.core.*;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

@Configuration
public class RabbitMQConfig {

    // 1. Exchange tanımla
    // 2. Queue tanımla
    // 3. Exchange -> Queue bağla (routing key ile)


    // DLQ sabitleri
    public static final String DLQ_EXCHANGE = "orders.dlx";
    public static final String DLQ_QUEUE    = "orders.dlq";
    public static final String DLQ_ROUTING_KEY = "orders.dead";

    // Dead Letter Exchange
    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(DLQ_EXCHANGE);
    }

    // Dead Letter Queue
    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(DLQ_QUEUE).build();
    }

    // DLQ binding
    @Bean
    public Binding deadLetterBinding() {
        return BindingBuilder
                .bind(deadLetterQueue())
                .to(deadLetterExchange())
                .with(DLQ_ROUTING_KEY);
    }

    //Direct Exchanges-------------------------------------------------------------
    // Sabitler
    public static final String EXCHANGE   = "orders.exchange";
    public static final String QUEUE      = "orders.queue";
    public static final String ROUTING_KEY = "orders.created";

    @Bean
    public DirectExchange ordersExchange() {
        return new DirectExchange(EXCHANGE);
    }

    @Bean
    public Queue ordersQueue() {
        return QueueBuilder.durable(QUEUE)
                .withArgument("x-dead-letter-exchange", DLQ_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DLQ_ROUTING_KEY)
                .withArgument("x-message-ttl", 10000)// 10sn içinde işlenmezse DLQ'ya
                .build();
    }




    @Bean
    public Binding ordersBinding() {
        return BindingBuilder
                .bind(ordersQueue())
                .to(ordersExchange())
                .with(ROUTING_KEY);
    }
    //Direct Exchanges sonu  -------------------------------------------------------------













    //FANOUT  Exchanges-------------------------------------------------------------
    public static final String FANOUT_EXCHANGE     = "orders.fanout";
    public static final String NOTIFICATION_QUEUE  = "orders.notification";
    public static final String INVOICE_QUEUE       = "orders.invoice";
    public static final String ANALYTICS_QUEUE     = "orders.analytics";

    @Bean
    public FanoutExchange ordersFanoutExchange() {
        return new FanoutExchange(FANOUT_EXCHANGE);
    }

    @Bean
    public Queue notificationQueue() {
        return QueueBuilder.durable(NOTIFICATION_QUEUE).build();
    }

    @Bean
    public Queue invoiceQueue() {
        return QueueBuilder.durable(INVOICE_QUEUE).build();
    }

    @Bean
    public Queue analyticsQueue() {
        return QueueBuilder.durable(ANALYTICS_QUEUE).build();
    }

    // Fanout ta routing key yok o yüzden hepsine gönderir
    @Bean
    public Binding notificationBinding() {
        return BindingBuilder.bind(notificationQueue()).to(ordersFanoutExchange());
    }

    @Bean
    public Binding invoiceBinding() {
        return BindingBuilder.bind(invoiceQueue()).to(ordersFanoutExchange());
    }

    @Bean
    public Binding analyticsBinding() {
        return BindingBuilder.bind(analyticsQueue()).to(ordersFanoutExchange());
    }
    //FANOUT  Exchange sonu -------------------------------------------------------------











    //Topic  Exchange  -------------------------------------------------------------

    // Topic Exchange sabitleri
    public static final String TOPIC_EXCHANGE         = "orders.topic";
    public static final String TOPIC_NOTIFICATION_QUEUE = "topic.notification";
    public static final String TOPIC_STOCK_QUEUE      = "topic.stock";
    public static final String TOPIC_ACCOUNTING_QUEUE = "topic.accounting";
    public static final String TOPIC_LOG_QUEUE        = "topic.log";

    @Bean
    public TopicExchange ordersTopicExchange() {
        return new TopicExchange(TOPIC_EXCHANGE);
    }

    @Bean public Queue topicNotificationQueue() {
        return QueueBuilder.durable(TOPIC_NOTIFICATION_QUEUE).build();
    }
    @Bean public Queue topicStockQueue() {
        return QueueBuilder.durable(TOPIC_STOCK_QUEUE).build();
    }
    @Bean public Queue topicAccountingQueue() {
        return QueueBuilder.durable(TOPIC_ACCOUNTING_QUEUE).build();
    }
    @Bean public Queue topicLogQueue() {
        return QueueBuilder.durable(TOPIC_LOG_QUEUE).build();
    }

    // Bindingler pattern ile
    @Bean
    public Binding topicNotificationBinding() {
        return BindingBuilder
                .bind(topicNotificationQueue())
                .to(ordersTopicExchange())
                .with("order.*");        // order.created, order.cancelled vs.
    }

    @Bean
    public Binding topicStockBinding() {
        return BindingBuilder
                .bind(topicStockQueue())
                .to(ordersTopicExchange())
                .with("order.cancelled"); // sadece iptal
    }

    @Bean
    public Binding topicAccountingBinding() {
        return BindingBuilder
                .bind(topicAccountingQueue())
                .to(ordersTopicExchange())
                .with("payment.*");      // tüm ödeme eventleri
    }

    @Bean
    public Binding topicLogBinding() {
        return BindingBuilder
                .bind(topicLogQueue())
                .to(ordersTopicExchange())
                .with("#.error");        // her şeyin hatası
    }

    // payment.* olursa payment.success gibi .dan sonraki tek bir kelimede kullanabilirsin
    //payment.# olur payment.order.success  2 den daha fazla  kelime olsa bile başta yada sondaki regexe göre alır
    //Topic  Exchange sonu  -------------------------------------------------------------





    //Headers  Exchange  -------------------------------------------------------------

    // Headers Exchange sabitleri
    public static final String HEADERS_EXCHANGE    = "orders.headers";
    public static final String HEADERS_TR_QUEUE    = "headers.tr";
    public static final String HEADERS_EU_QUEUE    = "headers.eu";

    @Bean
    public HeadersExchange ordersHeadersExchange() {
        return new HeadersExchange(HEADERS_EXCHANGE);
    }

    @Bean
    public Queue headersTrQueue() {
        return QueueBuilder.durable(HEADERS_TR_QUEUE).build();
    }

    @Bean
    public Queue headersEuQueue() {
        return QueueBuilder.durable(HEADERS_EU_QUEUE).build();
    }

    // whereAll -> tüm headerlar eşleşmeli (AND)
    @Bean
    public Binding headersTrBinding() {
        return BindingBuilder
                .bind(headersTrQueue())
                .to(ordersHeadersExchange())
                .whereAll(Map.of("region", "TR", "type", "order"))
                .match();
    }

    // whereAny -> herhangi biri eşleşse yeter (OR)
    @Bean
    public Binding headersEuBinding() {
        return BindingBuilder
                .bind(headersEuQueue())
                .to(ordersHeadersExchange())
                .whereAny("region", "type")
                .exist();
    }
    // 4. JSON dönüşümü için
    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}