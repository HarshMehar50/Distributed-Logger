package org.example.distributedlogger.server.storage;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.example.distributedlogger.common.LogEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
class LogEventRepository {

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
        insert.setString(4, StorableText.of(event.service()));
        insert.setString(5, StorableText.of(event.instance()));
        insert.setString(6, StorableText.of(event.message()));
        insert.setString(7, StorableText.of(event.traceId()));
        insert.setString(8, StorableText.of(event.stackTrace()));
        insert.setString(9, attributes(event.attributes()));
    }

    private String attributes(Map<String, String> attributes) {
        Map<String, String> storable = new LinkedHashMap<>();
        attributes.forEach((name, value) -> storable.put(StorableText.of(name), StorableText.of(value)));
        return json.writeValueAsString(storable);
    }

}
