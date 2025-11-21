# Классы

| Класс                 | Пакет                          | Описание                                  |
|-----------------------|--------------------------------|-------------------------------------------|
| `MessagingApp`        | com.example.messaging.app      | Main класс приложения                     |
| `BlockEvent`          | com.example.messaging.model    | Модель блокировки пользователей           |
| `Message`             | com.example.messaging.model    | Модель сообщения                          |
| `BannedWordProducer`  | com.example.messaging.producer | Продьюсер запрещенных слов                |
| `BlockedUserProducer` | com.example.messaging.producer | Продьюсер блокировок пользователей        |
| `MessageProducer`     | com.example.messaging.producer | Продьюсер сообщений                       |
| `CensorTransformer`   | com.example.messaging.streams  | Класс для трансформации запрещенных слов  |
| `JsonSerdes`          | com.example.messaging.streams  | Класс с сериализаторами/десериализаторами |
| `MessageProcessor`    | com.example.messaging.streams  | Класс обработки сообщений                 |
| `KafkaTopicUtils`     | com.example.messaging.utils    | Класс для создания топиков                |


## Логика работы приложения

1. **BlockedUser Producer** публикует сообщения в топик `blocked_users`. В сообщениях хранится информация по блокировкам каждым пользователем.
2. **BannedWord Producer** публикует сообщения в топик `banned_words`. В сообщениях хранятся запрещённые слова.
3. **Message Producer** публикует сообщения в топик `messages`. В сообщениях хранится информация о получателе, отправителе и сам текст сообщения.
4. **Message Processor**:
    - Фильтрует сообщения: блокирует сообщения от заблокированных пользователей.
    - Проверяет текст сообщения: заменяет запрещённые слова на допустимые.
    - Отправляет сообщения в итоговый топик `filtered_messages`.

---

## Инструкция по запуску

**Запустить файл docker-compose.yml в директории проекта**

   ```sh
      docker-compose up --build
   ```
Docker-compose соберет image java приложения, и поднимет кластер Kafka(Kraft) с Kafka UI 


## Проверка работы

1. Открыть Kafka UI на (http://localhost:8080/ui/clusters/kraft/all-topics?perPage=25)
   и убедиться, что сообщения поступили в топики:
    - `blocked_users`
    - `banned_words`
    - `messages`
    - `filtered_messages`
   

2. Убедиться, что в топике `filtered_messages` находится меньше сообщений чем в топике `messages`.
   Причем в некоторых сообщениях должны быть зацензурены плохие слова.