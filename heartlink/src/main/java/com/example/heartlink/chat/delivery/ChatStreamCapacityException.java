package com.example.heartlink.chat.delivery;

/** Thrown when the global per-instance SSE connection limit has been reached. */
final class ChatStreamCapacityException extends RuntimeException {
    ChatStreamCapacityException(String message) {
        super(message);
    }
}
