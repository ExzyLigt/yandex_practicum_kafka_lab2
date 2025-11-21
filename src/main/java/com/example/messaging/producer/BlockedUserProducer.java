package com.example.messaging.producer;

import com.example.messaging.model.BlockEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;


import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

// Продьюсер блокировок пользователей
@Slf4j
public class BlockedUserProducer {
    private static final String TOPIC = "blocked_users";

    public static void send_messages() throws Exception {
        String bs = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        );

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bs);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer");

        List<String> users = List.of("u1", "u2", "u3", "u4", "u5");

        ObjectMapper mapper = new ObjectMapper();

        // Блокируем рандомное количество заблокированных контактов для каждого пользователя
        // и отправляем данные в топик
        try (Producer<String, byte[]> producer = new KafkaProducer<>(props)) {
            for (String user : users) {
                int blocksCount = ThreadLocalRandom.current().nextInt(1, 3);
                Set<String> blockedSet = new HashSet<>();
                for (int i = 0; i < blocksCount; i++) {
                    String blockedUser;
                    do {
                        blockedUser = users.get(ThreadLocalRandom.current().nextInt(users.size()));
                    } while (blockedUser.equals(user) || blockedSet.contains(blockedUser));
                    blockedSet.add(blockedUser);

                    BlockEvent event = new BlockEvent(blockedUser);

                    byte[] value = mapper.writeValueAsBytes(event);
                    ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, user, value);
                    producer.send(record).get();

                    log.info("User {} blocked user {}", user, blockedUser);
                }
            }
        }
        log.info("Random block events sent");
    }
}
