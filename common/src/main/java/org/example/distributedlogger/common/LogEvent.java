package org.example.distributedlogger.common;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * One log line, in the form it has everywhere: sent by clients, stored in Kafka and in the database.
 *
 * @param id         set by the client, so that an event delivered twice is stored once
 * @param instance   which copy of the service logged this, such as a host name
 * @param traceId    shared by everything logged for one request, across services; may be null
 * @param stackTrace null if no exception was logged
 * @param attributes extra fields; never null
 */
public record LogEvent(
        UUID id,
        Instant timestamp,
        LogLevel level,
        String service,
        String instance,
        String message,
        String traceId,
        String stackTrace,
        Map<String, String> attributes) {

    public LogEvent {
        // Not Map.copyOf, which refuses null values.
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }

}
