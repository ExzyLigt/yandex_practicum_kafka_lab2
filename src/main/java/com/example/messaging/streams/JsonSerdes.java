package com.example.messaging.streams;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.*;

import java.util.Map;

// Класс с сериализаторами/десериализаторами
public class JsonSerdes {
    private static final ObjectMapper mapper = new ObjectMapper();

    // Создание Serde по простому классу, например Message.class
    public static <T> Serde<T> of(Class<T> clazz) {
        JsonSerializer<T> serializer = new JsonSerializer<>();
        JsonDeserializer<T> deserializer = new JsonDeserializer<>(clazz);
        return Serdes.serdeFrom(serializer, deserializer);
    }

    // Создание Serde по TypeReference, например для Set<String>
    public static <T> Serde<T> of(TypeReference<T> typeRef) {
        JsonSerializer<T> serializer = new JsonSerializer<>();
        JsonDeserializer<T> deserializer = new JsonDeserializer<>(typeRef);
        return Serdes.serdeFrom(serializer, deserializer);
    }

    // Универсальный сериализатор JSON для Kafka
    public static class JsonSerializer<T> implements Serializer<T> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) { }

        @Override
        public byte[] serialize(String topic, T data) {
            try {
                if (data == null) return null;
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Json serialization failed", e);
            }
        }

        @Override
        public void close() { }
    }

    // Универсальный десериализатор JSON для Kafka
    public static class JsonDeserializer<T> implements Deserializer<T> {
        private final Class<T> clazz;
        private final TypeReference<T> typeRef;

        public JsonDeserializer(Class<T> clazz) {
            this.clazz = clazz;
            this.typeRef = null;
        }

        public JsonDeserializer(TypeReference<T> typeRef) {
            this.clazz = null;
            this.typeRef = typeRef;
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) { }

        @Override
        public T deserialize(String topic, byte[] data) {
            try {
                if (data == null || data.length == 0) return null;
                if (clazz != null) {
                    return mapper.readValue(data, clazz);
                } else {
                    return mapper.readValue(data, typeRef);
                }
            } catch (Exception e) {
                throw new RuntimeException("Json deserialization failed", e);
            }
        }

        @Override
        public void close() { }
    }

    // Вспомогательный метод сериализации для продьюсеров
    public static <T> byte[] toBytes(T obj) {
        try {
            if (obj == null) return null;
            return mapper.writeValueAsBytes(obj);
        } catch (Exception e) {
            throw new RuntimeException("Json serialization error", e);
        }
    }
}
