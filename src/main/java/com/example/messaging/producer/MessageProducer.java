package com.example.messaging.producer;

import com.example.messaging.model.Message;
import com.example.messaging.streams.JsonSerdes;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

// Продьюсер сообщений
@Slf4j
public class MessageProducer {
    public static void send_messages() throws Exception {
        String bs = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        );

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bs);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer");

        try (Producer<String, byte[]> producer = new KafkaProducer<>(props)) {
            send(producer, "u1", "u2", "hello world");
            send(producer, "u3", "u2", "this is a bad message");
            send(producer, "u4", "u3", "ugly things happen");
            send(producer, "u5", "u1", "good morning");
            send(producer, "u1", "u5", "let's meet tonight");
            send(producer, "u2", "u4", "curse you");
            send(producer, "u3", "u5", "nice weather");
            send(producer, "u5", "u3", "watch out");
            send(producer, "u4", "u1", "bad bad bad");
            send(producer, "u1", "u3", "all good");
            send(producer, "u2", "u5", "hello ugly");
            send(producer, "u3", "u1", "no curses here");
            send(producer, "u4", "u2", "this is okay");
            send(producer, "u5", "u4", "you are bad");
            send(producer, "u1", "u4", "greetings");
            send(producer, "u2", "u3", "ugly truth");
            send(producer, "u3", "u1", "bad vibes");
            send(producer, "u4", "u5", "have a nice day");
            send(producer, "u5", "u2", "stay safe");
            send(producer, "u1", "u3", "bad words removed");
        }
        log.info("20 test messages sent to 'messages' topic.");
    }

    private static void send(Producer<String, byte[]> producer, String sender, String recipient, String text) throws Exception {
        Message message = new Message(sender, recipient, text);
        producer.send(new ProducerRecord<>("messages", recipient, JsonSerdes.toBytes(message))).get();
    }
}
