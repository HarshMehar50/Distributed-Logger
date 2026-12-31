package org.example.distributedlogger.server.storage;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletionException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

// Keeps messages that can never be stored in a topic of their own, unchanged and with the reason.
@Component
class DeadLetters {

    private static final int MAX_REASON = 500;

    private static final Logger log = LoggerFactory.getLogger(DeadLetters.class);

    private final KafkaTemplate<String, byte[]> kafka;
    private final String topic;

    DeadLetters(KafkaTemplate<String, byte[]> kafka, @Value("${logger.topic.dead-letter-name}") String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    // Returns once Kafka has stored the message. If it cannot, this fails and the batch is tried again.
    void send(ConsumerRecord<?, byte[]> message, Exception cause) {
        String source = message.topic() + "-" + message.partition() + "@" + message.offset();
        String reason = String.valueOf(cause.getMessage());
        reason = reason.length() > MAX_REASON ? reason.substring(0, MAX_REASON) : reason;

        ProducerRecord<String, byte[]> letter = new ProducerRecord<>(topic, message.value());
        letter.headers().add("source", source.getBytes(StandardCharsets.UTF_8));
        letter.headers().add("reason", reason.getBytes(StandardCharsets.UTF_8));
        try {
            kafka.send(letter).join();
        } catch (CompletionException e) {
            throw new IllegalStateException("Could not set aside message " + source, e);
        }
        // Without the reason, which can quote the event.
        log.warn("Moved message {} to {}: {}", source, topic, cause.getClass().getSimpleName());
    }

}
