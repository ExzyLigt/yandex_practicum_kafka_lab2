package com.example.messaging.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Properties;

// Продьюсер запрещенных слов
@Slf4j
public class BannedWordProducer {
    private static final String TOPIC = "banned_words";

    public static void send_messages() throws Exception {
        String bs = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        );

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bs);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        List<String> bannedWords = List.of("bad", "ugly", "curse");

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            for (String word : bannedWords) {
                producer.send(new ProducerRecord<>(TOPIC, word, "1")).get();
                log.info("Added banned word: {}", word);
            }
        }
        System.out.println("Banned words sent");
    }
}
