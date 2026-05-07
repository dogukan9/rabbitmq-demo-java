# RabbitMQ Demo — Spring Boot

RabbitMQ'nun temel kavramlarını ve Exchange tiplerini Spring Boot ile uygulamalı olarak öğrenmek amacıyla geliştirilmiş demo projesi.

## Neler Öğrenildi?

- **Exchange, Queue, Binding** — temel mimari
- **Direct Exchange** — routing key ile tam eşleşme
- **Fanout Exchange** — tüm queue'lara yayın
- **Topic Exchange** — pattern matching (`order.*`, `#.error`)
- **Headers Exchange** — çoklu kriter ile yönlendirme
- **Manuel ACK** — basicAck / basicNack
- **Dead Letter Queue (DLQ)** — işlenemeyen mesajları yakalama
- **TTL** — mesaj yaşam süresi


## Gereksinimler

- Java 17
- Docker
