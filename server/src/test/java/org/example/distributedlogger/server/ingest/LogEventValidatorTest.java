package org.example.distributedlogger.server.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogEventLimits;
import org.example.distributedlogger.common.LogLevel;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class LogEventValidatorTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private final LogEventValidator validator = new LogEventValidator(3, Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void acceptsAnEventWithOnlyTheRequiredFields() {
        assertThat(validator.validate(List.of(event(NOW, "orders", "", null, null, null)))).isEmpty();
    }

    @Test
    void limitsTheNumberOfEvents() {
        LogEvent event = event(NOW, "orders", "Hello", null, null, null);

        assertThat(validator.validate(Collections.nCopies(3, event))).isEmpty();
        assertThat(validator.validate(Collections.nCopies(4, event))).hasSize(1);
        assertThat(validator.validate(List.of())).hasSize(1);
        assertThat(validator.validate(null)).hasSize(1);
    }

    @Test
    void namesEveryMissingField() {
        LogEvent empty = new LogEvent(null, null, null, null, " ", null, null, null, null);

        assertThat(validator.validate(List.of(event(NOW, "orders", "Hello", null, null, null), empty)))
                .containsExactlyInAnyOrder(
                        "events[1].id: is required",
                        "events[1].timestamp: is required",
                        "events[1].level: is required",
                        "events[1].service: must not be blank",
                        "events[1].instance: must not be blank",
                        "events[1].message: is required");
        assertThat(validator.validate(Collections.singletonList(null))).containsExactly("events[0]: must not be null");
    }

    @Test
    void refusesImpossibleTimestamps() {
        assertThat(validator.validate(List.of(at(NOW.plus(Duration.ofDays(1)))))).isEmpty();
        assertThat(validator.validate(List.of(at(NOW.plus(Duration.ofDays(1)).plusMillis(1))))).hasSize(1);
        assertThat(validator.validate(List.of(at(Instant.EPOCH.minusMillis(1))))).hasSize(1);
    }

    @Test
    void refusesValuesOneCharacterTooLong() {
        LogEvent tooLong = new LogEvent(UUID.randomUUID(), NOW, LogLevel.INFO,
                "x".repeat(LogEventLimits.SERVICE + 1), "x".repeat(LogEventLimits.INSTANCE + 1),
                "x".repeat(LogEventLimits.MESSAGE + 1), "x".repeat(LogEventLimits.TRACE_ID + 1),
                "x".repeat(LogEventLimits.STACK_TRACE + 1),
                Map.of("x".repeat(LogEventLimits.ATTRIBUTE_NAME + 1), "",
                        "value", "x".repeat(LogEventLimits.ATTRIBUTE_VALUE + 1)));

        assertThat(validator.validate(List.of(tooLong))).hasSize(7);
    }

    @Test
    void limitsTheNumberOfAttributes() {
        assertThat(validator.validate(List.of(withAttributes(LogEventLimits.ATTRIBUTES)))).isEmpty();
        assertThat(validator.validate(List.of(withAttributes(LogEventLimits.ATTRIBUTES + 1)))).hasSize(1);
    }

    @Test
    void doesNotListEndlessErrors() {
        LogEventValidator large = new LogEventValidator(1000, Clock.fixed(NOW, ZoneOffset.UTC));
        LogEvent empty = new LogEvent(null, null, null, null, null, null, null, null, null);

        assertThat(large.validate(Collections.nCopies(1000, empty))).hasSize(LogEventValidator.MAX_ERRORS);
    }

    // Otherwise Kafka would refuse an event that the API calls valid, and the client would retry forever.
    @Test
    void theLargestValidEventFitsInOneKafkaMessage() {
        String worst = "\u0001"; // Written as six bytes.
        Map<String, String> attributes = new HashMap<>();
        for (int i = 0; i < LogEventLimits.ATTRIBUTES; i++) {
            attributes.put(i + worst.repeat(LogEventLimits.ATTRIBUTE_NAME - 2),
                    worst.repeat(LogEventLimits.ATTRIBUTE_VALUE));
        }
        LogEvent largest = new LogEvent(UUID.randomUUID(), NOW, LogLevel.ERROR,
                "x" + worst.repeat(LogEventLimits.SERVICE - 1), "x" + worst.repeat(LogEventLimits.INSTANCE - 1),
                worst.repeat(LogEventLimits.MESSAGE), worst.repeat(LogEventLimits.TRACE_ID),
                worst.repeat(LogEventLimits.STACK_TRACE), attributes);

        assertThat(validator.validate(List.of(largest))).isEmpty();
        // Leaves 10 kB for what Kafka adds.
        assertThat(new JsonMapper().writeValueAsString(largest).getBytes(StandardCharsets.UTF_8))
                .hasSizeLessThan(1024 * 1024 - 10_000);
    }

    private static LogEvent at(Instant timestamp) {
        return event(timestamp, "orders", "Hello", null, null, null);
    }

    private static LogEvent withAttributes(int count) {
        Map<String, String> attributes = new HashMap<>();
        for (int i = 0; i < count; i++) {
            attributes.put("name" + i, null);
        }
        return event(NOW, "orders", "Hello", null, null, attributes);
    }

    private static LogEvent event(Instant timestamp, String service, String message, String traceId,
            String stackTrace, Map<String, String> attributes) {
        return new LogEvent(UUID.randomUUID(), timestamp, LogLevel.INFO, service, "orders-1", message, traceId,
                stackTrace, attributes);
    }

}
