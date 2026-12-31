package org.example.distributedlogger.server.ingest;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.example.distributedlogger.common.LogEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class LogEventProducer {

    private final KafkaTemplate<String, byte[]> kafka;
    private final JsonMapper json;
    private final String topic;

    LogEventProducer(KafkaTemplate<String, byte[]> kafka, JsonMapper json,
            @Value("${logger.topic.name}") String topic) {
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
    }

    /*
      Returns once Kafka has stored all events. If this fails, some of them may have been stored. The
      caller can safely send the whole batch again, because events are stored once per id.
     */
    void send(List<LogEvent> events) {
        List<byte[]> values = events.stream().map(json::writeValueAsBytes).toList();
        try {
            List<CompletableFuture<?>> sent = new ArrayList<>(values.size());
            for (byte[] value : values) {
                // Without a key, Kafka fills one partition's batch at a time, which is the fastest way.
                // Order does not matter: events are sorted by their timestamp when read.
                sent.add(kafka.send(topic, value));
            }
            CompletableFuture.allOf(sent.toArray(CompletableFuture[]::new)).join();
        } catch (KafkaException | CompletionException e) {
            throw new KafkaUnavailableException(e);
        }
    }

}
