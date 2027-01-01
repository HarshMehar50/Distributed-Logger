package org.example.distributedlogger.server.search;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;

/*
  The position of the last event on a page. It holds the values to continue from instead of just an id,
  so paging still works if that event is deleted in the meantime.
 */
record Cursor(Instant timestamp, UUID id) {

    static Cursor at(LogEvent event) {
        return new Cursor(event.timestamp(), event.id());
    }

    // Throws an IllegalArgumentException if the text is not a cursor.
    static Cursor parse(String text) {
        String[] parts = new String(Base64.getUrlDecoder().decode(text), StandardCharsets.UTF_8).split("_", 2);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Not a cursor");
        }
        try {
            return new Cursor(Instant.parse(parts[0]), UUID.fromString(parts[1]));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Not a cursor", e);
        }
    }

    // Encoded so that it can go in a URL as it is, and so that nobody relies on what is inside.
    @Override
    public String toString() {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((timestamp + "_" + id).getBytes(StandardCharsets.UTF_8));
    }

}
