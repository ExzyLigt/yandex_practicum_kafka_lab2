package com.example.messaging.streams;

import com.example.messaging.model.*;
import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;
import java.util.*;

// Класс обработки сообщений
public class MessageProcessor {
    //Метод для построения пайплайна обработки сообщений
    public static void buildTopology(StreamsBuilder builder)  {
        // KTable с блокировками на получателя
        KTable<String, Set<String>> blocked =
                builder.stream("blocked_users", Consumed.with(Serdes.String(), JsonSerdes.of(BlockEvent.class)))
                        .groupByKey()
                        .aggregate(
                                HashSet::new,
                                (user, event, acc) -> {
                                    acc.add(event.blockedUserId());
                                    return acc;
                                },
                                Materialized.<String, Set<String>, KeyValueStore<Bytes, byte[]>>as("blocked-store")
                                        .withKeySerde(Serdes.String()).withValueSerde(JsonSerdes.of(new com.fasterxml.jackson.core.type.TypeReference<Set<String>>(){}))
                        );

        // banned_words — глобальная таблица запрещённых слов
        GlobalKTable<String, String> bannedWords = builder.globalTable("banned_words",
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.<String,String,KeyValueStore<Bytes,byte[]>>as("banned-store")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.String()));

        // Поток входящих сообщений
        KStream<String, Message> messages = builder
                .stream("messages", Consumed.with(Serdes.String(), JsonSerdes.of(Message.class)));

        // Фильтрация по блокам
        KStream<String, Message> filteredByBlock = messages
                .leftJoin(
                        blocked,
                        (msg, blockedSet) -> new Enriched(msg, blockedSet == null ? Set.of() : blockedSet),
                        Joined.with(Serdes.String(), JsonSerdes.of(Message.class), JsonSerdes.of(new TypeReference<Set<String>>() {}))
                ).filter((recipientId, enriched) -> !enriched.blocked.contains(enriched.msg.senderId()))
                .mapValues(enriched -> enriched.msg);


        // Цензурируем и отправляем в итоговый топик
        KStream<String, Message> censoredMessages = filteredByBlock
                .transformValues(() -> new CensorTransformer("banned-store"), Named.as("censor-transformer"));

        censoredMessages.to("filtered_messages", Produced.with(Serdes.String(), JsonSerdes.of(Message.class)));
    }

    //Вспомогательный класс для обогащения сообщений
    static class Enriched {
        public final Message msg;
        public final Set<String> blocked;

        Enriched(Message m, Set<String> b) {
            this.msg = m;
            this.blocked = b;
        }
    }
}
