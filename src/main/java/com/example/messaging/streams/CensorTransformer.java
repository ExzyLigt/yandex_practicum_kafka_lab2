package com.example.messaging.streams;

import com.example.messaging.model.Message;
import org.apache.kafka.streams.kstream.ValueTransformerWithKey;
import org.apache.kafka.streams.processor.*;
import org.apache.kafka.streams.state.*;


//Класс для трансформации запрещенных слов
public class CensorTransformer implements ValueTransformerWithKey<String, Message, Message> {
    private final String storeName;
    private KeyValueStore<String, String> bannedStore;
    public CensorTransformer(String storeName) {
        this.storeName = storeName;
    }

    @Override
    public void init(ProcessorContext context) {
        bannedStore = context.getStateStore(storeName);
    }

    /* Разделяем сообщения по словам, и смотрим, есть ли слово в StateStore с запрещенными словами,
    если да, то заменяем слово на символы
    */
    @Override
    public Message transform(String readOnlyKey, Message value) {
        if (value == null || value.text() == null) return value;
        String[] tokens = value.text().split("\\b");
        for (int i=0; i<tokens.length; i++) {
            if (tokens[i] != null && bannedStore.get(tokens[i].toLowerCase()) != null) {
                tokens[i] = "*".repeat(Math.min(tokens[i].length(), 8));
            }
        }
        return value.withText(String.join("", tokens));
    }
    @Override
    public void close() {}
}
