package org.example.distributedlogger.server.storage;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.example.distributedlogger.common.LogEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
class LogEventRepository {

    // Valid in JSON but not in PostgreSQL: U+0000, and half of a surrogate pair such as an emoji that was
    // cut in two. Whole pairs do not match, because Java matches them as one character.
    private static final Pattern NOT_STORABLE = Pattern.compile("[\\x{0}\\x{D800}-\\x{DFFF}]");

    private static final String INSERT = """
            INSERT INTO log_events
                (id, logged_at, level, service, instance, message, trace_id, stack_trace, attributes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)
            ON CONFLICT (id) DO NOTHING
            """;

    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    LogEventRepository(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    // Stores all events or, if this fails, none. Ignores events whose id is already stored. An event that
    // can never be stored causes a DataIntegrityViolationException or a DateTimeException.
    @Transactional
    public void insert(List<LogEvent> events) {
        if (!events.isEmpty()) {
            jdbc.batchUpdate(INSERT, events, events.size(), this::setValues);
        }
    }

    // Missing values are passed on as null. The database refuses them where they are required.
    private void setValues(PreparedStatement insert, LogEvent event) throws SQLException {
        Instant timestamp = event.timestamp();
        insert.setObject(1, event.id(), Types.OTHER);
        insert.setObject(2, timestamp == null ? null : timestamp.atOffset(ZoneOffset.UTC),
                Types.TIMESTAMP_WITH_TIMEZONE);
        insert.setString(3, event.level() == null ? null : event.level().name());
        insert.setString(4, storable(event.service()));
        insert.setString(5, storable(event.instance()));
        insert.setString(6, storable(event.message()));
        insert.setString(7, storable(event.traceId()));
        insert.setString(8, storable(event.stackTrace()));
        insert.setString(9, attributes(event.attributes()));
    }

    private String attributes(Map<String, String> attributes) {
        Map<String, String> storable = new LinkedHashMap<>();
        attributes.forEach((name, value) -> storable.put(storable(name), storable(value)));
        return json.writeValueAsString(storable);
    }

    static String storable(String text) {
        return text == null ? null : NOT_STORABLE.matcher(text).replaceAll("\uFFFD");
    }

}
