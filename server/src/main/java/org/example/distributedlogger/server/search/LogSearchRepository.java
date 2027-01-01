package org.example.distributedlogger.server.search;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import org.example.distributedlogger.server.storage.StorableText;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

@Repository
class LogSearchRepository {

    private static final String SELECT = """
            SELECT id, logged_at, level, service, instance, message, trace_id, stack_trace, attributes
            FROM log_events
            """;

    private static final TypeReference<Map<String, String>> ATTRIBUTES = new TypeReference<>() {
    };

    // Its own, because the time limit must not apply to storing events.
    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    LogSearchRepository(DataSource dataSource, JsonMapper json, @Value("${logger.search.timeout}") Duration timeout) {
        this.jdbc = new JdbcTemplate(dataSource);
        this.jdbc.setQueryTimeout(Math.toIntExact(Math.max(1, timeout.toSeconds())));
        this.json = json;
    }

    // Newest first.
    List<LogEvent> search(LogQuery query, int limit) {
        List<String> conditions = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        if (query.service() != null) {
            conditions.add("service = ?");
            values.add(StorableText.of(query.service()));
        }
        if (!query.levels().isEmpty())
            conditions.add(query.levels().stream().map(LogLevel::name).collect(Collectors.joining("', '", "level IN ('", "')")));

        if (query.from() != null) {
            conditions.add("logged_at >= ?");
            values.add(time(query.from()));
        }
        if (query.to() != null) {
            conditions.add("logged_at < ?");
            values.add(time(query.to()));
        }
        if (query.traceId() != null) {
            conditions.add("trace_id = ?");
            values.add(StorableText.of(query.traceId()));
        }
        if (query.text() != null) {
            conditions.add("message ILIKE ?");
            values.add("%" + escapeWildcards(StorableText.of(query.text())) + "%");
        }
        if (query.after() != null) {
            conditions.add("(logged_at, id) < (?, ?)");
            values.add(time(query.after().timestamp()));
            values.add(query.after().id());
        }
        values.add(limit);
        String where = conditions.isEmpty() ? "" : "WHERE " + String.join(" AND ", conditions);
        return jdbc.query(SELECT + where + " ORDER BY logged_at DESC, id DESC LIMIT ?", this::toEvent, values.toArray());
    }

    // Oldest first, to read as a story.
    List<LogEvent> trace(String traceId, int limit) {
        return jdbc.query(SELECT + "WHERE trace_id = ? ORDER BY logged_at, id LIMIT ?", this::toEvent,
                StorableText.of(traceId), limit);
    }

    private LogEvent toEvent(ResultSet row, int number) throws SQLException {
        return new LogEvent(
                row.getObject("id", UUID.class),
                row.getObject("logged_at", OffsetDateTime.class).toInstant(),
                LogLevel.valueOf(row.getString("level")),
                row.getString("service"),
                row.getString("instance"),
                row.getString("message"),
                row.getString("trace_id"),
                row.getString("stack_trace"),
                json.readValue(row.getString("attributes"), ATTRIBUTES));
    }

    private static OffsetDateTime time(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    // So that searching for "100%" finds exactly that.
    private static String escapeWildcards(String text) {
        return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

}
