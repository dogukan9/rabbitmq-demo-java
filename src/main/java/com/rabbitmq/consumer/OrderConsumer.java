package com.rabbitmq.consumer;

import com.rabbitmq.client.Channel;
import com.rabbitmq.config.RabbitMQConfig;
import com.rabbitmq.model.OrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Slf4j
@Component
public class OrderConsumer {

    private void process(Message message, Channel channel, Runnable logic) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            logic.run();
            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("Hata: {}", e.getMessage());
            //channel.basicNack(tag, false, false); // 2.false = tekrar koyma, DLQ'ya git
            channel.basicNack(tag, false, true); // true: tekrar dene
        }
    }
    @RabbitListener(queues = RabbitMQConfig.NOTIFICATION_QUEUE)
    public void onNotification(OrderMessage orderMessage,
                               Message message,
                               Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[BİLDİRİM] Email gönderiliyor -> userId={} orderId={}",
                        orderMessage.userId(), orderMessage.orderId())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.INVOICE_QUEUE)
    public void onInvoice(OrderMessage orderMessage,
                          Message message,
                          Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[FATURA] PDF oluşturuluyor -> orderId={} amount={}",
                        orderMessage.orderId(), orderMessage.amount())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.ANALYTICS_QUEUE)
    public void onAnalytics(OrderMessage orderMessage,
                            Message message,
                            Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[ANALİTİK] Sipariş kaydedildi -> product={} amount={}",
                        orderMessage.product(), orderMessage.amount())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.TOPIC_NOTIFICATION_QUEUE)
    public void onTopicNotification(OrderMessage orderMessage,
                                    Message message,
                                    Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[BİLDİRİM-TOPIC] Sipariş eventi → orderId={}", orderMessage.orderId())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.TOPIC_STOCK_QUEUE)
    public void onTopicStock(OrderMessage orderMessage,
                             Message message,
                             Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[STOK] Sipariş iptal → orderId={}", orderMessage.orderId())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.TOPIC_ACCOUNTING_QUEUE)
    public void onTopicAccounting(OrderMessage orderMessage,
                                  Message message,
                                  Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[MUHASEBE] Ödeme eventi → orderId={} amount={}",
                        orderMessage.orderId(), orderMessage.amount())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.TOPIC_LOG_QUEUE)
    public void onTopicLog(OrderMessage orderMessage,
                           Message message,
                           Channel channel) throws IOException {
        process(message, channel, () ->
                log.error("[LOG] Hata eventi yakalandı → orderId={}", orderMessage.orderId())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.HEADERS_TR_QUEUE)
    public void onHeadersTr(OrderMessage orderMessage,
                            Message message,
                            Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[TR] Türkiye siparişi → orderId={}", orderMessage.orderId())
        );
    }

    @RabbitListener(queues = RabbitMQConfig.HEADERS_EU_QUEUE)
    public void onHeadersEu(OrderMessage orderMessage,
                            Message message,
                            Channel channel) throws IOException {
        process(message, channel, () ->
                log.info("[EU] Avrupa siparişi → orderId={}", orderMessage.orderId())
        );
    }


    @RabbitListener(queues = RabbitMQConfig.DLQ_QUEUE)
    public void onDeadLetter(OrderMessage orderMessage,
                             Message message,
                             Channel channel) throws IOException {
        log.error("[DLQ] İşlenemeyen mesaj → orderId={} product={}",
                orderMessage.orderId(), orderMessage.product());

        // burada hata alınan kayıtı db ye kaydedebilirsin ,sonra bakılsın sonra ACK gönder — DLQ'dan siler
        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
    }
}
