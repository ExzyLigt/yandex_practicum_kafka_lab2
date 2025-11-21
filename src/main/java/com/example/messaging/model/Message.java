package com.example.messaging.model;

//Модель сообщения
public record Message(String senderId, String recipientId, String text) {
    public Message withText(String newText) {
        return new Message(senderId, recipientId, newText);
    }
}
