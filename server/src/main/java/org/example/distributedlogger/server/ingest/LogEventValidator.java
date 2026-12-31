package org.example.distributedlogger.server.ingest;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogEventLimits;

// Finds what is wrong with a batch. Written by hand so that the client library, which shares LogEvent,
// does not need a validation framework.
class LogEventValidator {

    // Enough to see what is wrong, without a huge response when every event is.
    static final int MAX_ERRORS = 20;

    // Clocks differ a little between machines. Anything further off is a mistake, such as milliseconds
    // sent as seconds.
    private static final Duration MAX_AHEAD = Duration.ofDays(1);

    private final int maxEvents;
    private final Clock clock;

    LogEventValidator(int maxEvents, Clock clock) {
        this.maxEvents = maxEvents;
        this.clock = clock;
    }

    // Returns no errors if the batch is valid.
    List<String> validate(List<LogEvent> events) {
        if (events == null || events.isEmpty() || events.size() > maxEvents) {
            return List.of("events: must contain 1 to " + maxEvents + " events");
        }
        List<String> errors = new ArrayList<>();
        Instant latest = clock.instant().plus(MAX_AHEAD);
        for (int i = 0; i < events.size() && errors.size() < MAX_ERRORS; i++) {
            validate(events.get(i), "events[" + i + "]", latest, errors);
        }
        return errors.size() > MAX_ERRORS ? List.copyOf(errors.subList(0, MAX_ERRORS)) : errors;
    }

    private static void validate(LogEvent event, String path, Instant latest, List<String> errors) {
        if (event == null) {
            errors.add(path + ": must not be null");
            return;
        }
        required(event.id(), path + ".id", errors);
        required(event.level(), path + ".level", errors);
        if (required(event.timestamp(), path + ".timestamp", errors)
                && (event.timestamp().isBefore(Instant.EPOCH) || event.timestamp().isAfter(latest))) {
            errors.add(path + ".timestamp: must be between 1970 and one day from now");
        }
        name(event.service(), LogEventLimits.SERVICE, path + ".service", errors);
        name(event.instance(), LogEventLimits.INSTANCE, path + ".instance", errors);
        // May be empty, because logging an empty line is allowed.
        if (required(event.message(), path + ".message", errors)) {
            length(event.message(), LogEventLimits.MESSAGE, path + ".message", errors);
        }
        length(event.traceId(), LogEventLimits.TRACE_ID, path + ".traceId", errors);
        length(event.stackTrace(), LogEventLimits.STACK_TRACE, path + ".stackTrace", errors);

        if (event.attributes().size() > LogEventLimits.ATTRIBUTES) {
            errors.add(path + ".attributes: must not have more than " + LogEventLimits.ATTRIBUTES + " entries");
            return;
        }
        event.attributes().forEach((name, value) -> {
            // The name is left out of the message if it is the problem, because it can be very long.
            if (name.isBlank() || name.length() > LogEventLimits.ATTRIBUTE_NAME) {
                errors.add(path + ".attributes: names must have 1 to " + LogEventLimits.ATTRIBUTE_NAME
                        + " characters");
            } else {
                length(value, LogEventLimits.ATTRIBUTE_VALUE, path + ".attributes." + name, errors);
            }
        });
    }

    private static void name(String value, int max, String path, List<String> errors) {
        if (value == null || value.isBlank()) {
            errors.add(path + ": must not be blank");
        } else {
            length(value, max, path, errors);
        }
    }

    private static boolean required(Object value, String path, List<String> errors) {
        if (value == null) {
            errors.add(path + ": is required");
        }
        return value != null;
    }

    private static void length(String value, int max, String path, List<String> errors) {
        if (value != null && value.length() > max) {
            errors.add(path + ": must not be longer than " + max + " characters");
        }
    }

}
