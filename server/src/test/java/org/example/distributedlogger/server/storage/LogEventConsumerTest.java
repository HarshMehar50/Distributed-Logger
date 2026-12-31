package org.example.distributedlogger.server.storage;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import tools.jackson.databind.json.JsonMapper;

// Offsets are committed when store returns, so whatever is not stored or set aside by then is lost.
class LogEventConsumerTest {

    private final LogEventRepository repository = mock(LogEventRepository.class);
    private final DeadLetters deadLetters = mock(DeadLetters.class);
    private final LogEventConsumer consumer = new LogEventConsumer(repository, deadLetters, new JsonMapper());

    private final ConsumerRecord<String, byte[]> good = message(0, "{\"message\": \"good\"}");
    private final ConsumerRecord<String, byte[]> bad = message(1, "{\"message\": \"bad\"}");
    private final ConsumerRecord<String, byte[]> malformed = message(2, "{");

    @Test
    void failsIfTheDatabaseIsDown() {
        doThrow(new DataAccessResourceFailureException("Down")).when(repository).insert(any());

        // The malformed message must wait too, or it would be set aside again with every attempt.
        assertThatThrownBy(() -> consumer.store(List.of(malformed, good)))
                .isInstanceOf(DataAccessResourceFailureException.class);
        verify(deadLetters, never()).send(any(), any());
    }

    @Test
    void failsIfTheDatabaseGoesDownWhileStoringOneByOne() {
        doThrow(new DataIntegrityViolationException("Refused")).when(repository).insert(argThat(e -> e != null && e.size() == 2));
        doThrow(new DataAccessResourceFailureException("Down")).when(repository).insert(argThat(e -> e != null && e.size() == 1));

        assertThatThrownBy(() -> consumer.store(List.of(good, bad)))
                .isInstanceOf(DataAccessResourceFailureException.class);
        verify(deadLetters, never()).send(any(), any());
    }

    @Test
    void failsIfABadMessageCannotBeSetAside() {
        doThrow(new IllegalStateException("Kafka is down")).when(deadLetters).send(any(), any());

        assertThatThrownBy(() -> consumer.store(List.of(malformed))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void setsAsideOnlyTheEventsThatAreRefused() {
        doThrow(new DataIntegrityViolationException("Refused")).when(repository)
                .insert(argThat(events -> events != null
                        && events.stream().anyMatch(event -> event.message().equals("bad"))));

        assertThatCode(() -> consumer.store(List.of(good, bad, malformed))).doesNotThrowAnyException();

        verify(repository).insert(argThat(events -> events.size() == 1 && events.getFirst().message().equals("good")));
        verify(deadLetters).send(eq(bad), any());
        verify(deadLetters).send(eq(malformed), any());
        verify(deadLetters, never()).send(eq(good), any());
    }

    private static ConsumerRecord<String, byte[]> message(long offset, String value) {
        return new ConsumerRecord<>("log-events", 0, offset, null, value.getBytes(StandardCharsets.UTF_8));
    }

}
