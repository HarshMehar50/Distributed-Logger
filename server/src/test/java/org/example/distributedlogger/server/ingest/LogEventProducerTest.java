package org.example.distributedlogger.server.ingest;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

@SuppressWarnings("unchecked")
class LogEventProducerTest {

    private final KafkaTemplate<String, byte[]> kafka = mock(KafkaTemplate.class);
    private final LogEventProducer producer = new LogEventProducer(kafka, new JsonMapper(), "log-events");
    private final List<LogEvent> events = Collections.nCopies(3, new LogEvent(UUID.randomUUID(), Instant.now(),
            LogLevel.INFO, "orders", "orders-1", "Hello", null, null, null));

    @Test
    void failsIfKafkaDoesNotStoreOneOfTheEvents() {
        when(kafka.send(eq("log-events"), any(byte[].class))).thenReturn(
                CompletableFuture.completedFuture(null),
                CompletableFuture.failedFuture(new KafkaException("Too slow")),
                CompletableFuture.completedFuture(null));

        assertThatThrownBy(() -> producer.send(events)).isInstanceOf(KafkaUnavailableException.class);
    }

    // Each send waits several seconds when Kafka is down, so trying all events could take an hour.
    @Test
    void stopsAtTheFirstEventThatCannotBeSent() {
        when(kafka.send(eq("log-events"), any(byte[].class))).thenThrow(new KafkaException("No brokers"));

        assertThatThrownBy(() -> producer.send(events)).isInstanceOf(KafkaUnavailableException.class);
        verify(kafka, times(1)).send(eq("log-events"), any(byte[].class));
    }

}
