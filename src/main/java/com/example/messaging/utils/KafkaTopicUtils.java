package com.example.messaging.utils;

import org.apache.kafka.clients.admin.*;
import java.util.*;


//Класс для создания топиков
public class KafkaTopicUtils {
    public static void ensureTopics(List<String> topics, String bootstrapServers) throws Exception {
        try (AdminClient adminClient = AdminClient.create(Map.of("bootstrap.servers", bootstrapServers))) {
            List<NewTopic> newTopics = new ArrayList<>();
            for (String name : topics) {
                newTopics.add(new NewTopic(name, 3, (short)1));
            }
            adminClient.createTopics(newTopics);
        }
    }
}
