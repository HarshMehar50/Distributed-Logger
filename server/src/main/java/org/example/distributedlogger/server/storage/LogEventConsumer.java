package org.example.distributedlogger.server.storage;

import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.distributedlogger.common.LogEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/*
  Moves events from Kafka to the database. Kafka is told that a batch is done only after this returns,
  so a crash at any point means the batch is read again. The database ignores what it already has.
 */
@Component
class LogEventConsumer {

    private record Parsed(ConsumerRecord<?, byte[]> message, LogEvent event) {
    }

    private static final Logger log = LoggerFactory.getLogger(LogEventConsumer.class);

    private final LogEventRepository repository;
    private final DeadLetters deadLetters;
    private final JsonMapper json;

    LogEventConsumer(LogEventRepository repository, DeadLetters deadLetters, JsonMapper json) {
        this.repository = repository;
        this.deadLetters = deadLetters;
        this.json = json;
    }

    // An exception from here makes the whole batch be tried again, see StorageConfiguration.
    @KafkaListener(id = "log-storage", topics = "${logger.topic.name}", batch = "true")
    void store(List<ConsumerRecord<String, byte[]>> messages) {
        List<Parsed> parsed = new ArrayList<>(messages.size());
        Map<ConsumerRecord<?, byte[]>, Exception> bad = new LinkedHashMap<>();
        for (ConsumerRecord<String, byte[]> message : messages) {
            try {
                parsed.add(new Parsed(message, parse(message.value())));
            } catch (JacksonException | IllegalArgumentException e) {
                bad.put(message, e);
            }
        }
        try {
            repository.insert(parsed.stream().map(Parsed::event).toList());
        } catch (DataIntegrityViolationException | DateTimeException e) {
            log.warn("A batch of {} events contains one that cannot be stored. Storing them one by one",
                    parsed.size());
            storeOneByOne(parsed, bad);
        }
        // Last, so that they are not set aside again each time that storing the others has to be repeated.
        bad.forEach(deadLetters::send);
    }

    // Finds the events that can never be stored, so that they do not hold up the others.
    private void storeOneByOne(List<Parsed> parsed, Map<ConsumerRecord<?, byte[]>, Exception> bad) {
        for (Parsed one : parsed) {
            try {
                repository.insert(List.of(one.event()));
            } catch (DataIntegrityViolationException | DateTimeException e) {
                bad.put(one.message(), e);
            }
        }
    }

    private LogEvent parse(byte[] value) {
        LogEvent event = value == null ? null : json.readValue(value, LogEvent.class);
        if (event == null) {
            throw new IllegalArgumentException("The message is empty");
        }
        return event;
    }

}
