package com.demo;

import org.apache.kafka.clients.producer.*;
import java.util.Properties;

public class OrderProducer {

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                  "localhost:9092,localhost:9093,localhost:9094");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                  "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                  "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 10; i++) {
                String key   = "user-" + (i % 3);
                String value = "order-" + i;

                ProducerRecord<String, String> record =
                    new ProducerRecord<>("orders", key, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("❌ Erreur : " + exception.getMessage());
                    } else {
                        System.out.printf("✅ partition=%d | offset=%d | key=%s | value=%s%n",
                            metadata.partition(),
                            metadata.offset(),
                            key,
                            value);
                    }
                });
            }
            producer.flush();
        }
    }
}