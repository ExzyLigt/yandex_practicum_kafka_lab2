package com.example.messaging.app;

import com.example.messaging.producer.BannedWordProducer;
import com.example.messaging.producer.BlockedUserProducer;
import com.example.messaging.producer.MessageProducer;
import com.example.messaging.streams.*;
import com.example.messaging.utils.KafkaTopicUtils;
import org.apache.kafka.streams.*;
import java.util.*;

// Main класс приложения
public class MessagingApp {
    public static void main(String[] args) throws Exception {
        String bs = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        );

        // Создаем топики
        KafkaTopicUtils.ensureTopics(
                List.of("messages", "filtered_messages", "blocked_users", "banned_words"),
                bs
        );

        // Генерируем тестовые данные
        BlockedUserProducer.send_messages();
        MessageProducer.send_messages();
        BannedWordProducer.send_messages();

        // Строим топологию
        StreamsBuilder builder = new StreamsBuilder();
        MessageProcessor.buildTopology(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "msg-filter-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bs);
        props.put("allow.auto.create.topics", "false");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
