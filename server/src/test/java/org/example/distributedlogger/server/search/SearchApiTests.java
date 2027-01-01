package org.example.distributedlogger.server.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import org.example.distributedlogger.server.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class SearchApiTests {

    private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");

    @Autowired
    private MockMvcTester mvc;

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private JsonMapper json;

    // Each test only searches the events of its own service.
    private final String service = "service-" + UUID.randomUUID();

    @Test
    void findsWhatWasSentWithEveryFieldIntact() {
        LogEvent event = new LogEvent(UUID.randomUUID(), Instant.parse("2026-01-01T00:00:00.123456Z"), LogLevel.ERROR,
                service, "instance-1", "Payment failed: 5 €, 😀", "trace-1", "Exception\n\tat here",
                Map.of("order", "42"));

        assertThat(mvc.post().uri("/logs").contentType(MediaType.APPLICATION_JSON)
                .content(json.writeValueAsString(Map.of("events", List.of(event))))).hasStatus(202);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(search().events()).containsExactly(event));
    }

    @Test
    void filtersByLevel() {
        for (LogLevel level : LogLevel.values()) {
            store(NOON, level, level.name(), null);
        }

        assertThat(messages("level", "ERROR")).containsExactly("ERROR");
        assertThat(messages("level", "WARN,ERROR")).containsExactlyInAnyOrder("WARN", "ERROR");
        assertThat(messages("level", "DEBUG", "level", "ERROR")).containsExactlyInAnyOrder("DEBUG", "ERROR");
        assertThat(messages("level", "")).hasSize(5);
    }

    @Test
    void filtersByTimeIncludingFromButNotTo() {
        store(NOON.minusSeconds(1), LogLevel.INFO, "before", null);
        store(NOON, LogLevel.INFO, "noon", null);
        store(NOON.plusSeconds(1), LogLevel.INFO, "after", null);

        assertThat(messages("from", "2026-01-01T12:00:00Z")).containsExactly("after", "noon");
        assertThat(messages("to", "2026-01-01T12:00:00Z")).containsExactly("before");
        assertThat(messages("from", "2026-01-01T17:30:00+05:30", "to", "2026-01-01T12:00:01Z")).containsExactly("noon");
    }

    @Test
    void findsTextAnywhereInTheMessage() {
        store(NOON, LogLevel.INFO, "Payment of 100% FAILED", null);
        store(NOON, LogLevel.INFO, "Payment of 100 EUR done", null);
        store(NOON, LogLevel.INFO, "C:\\temp\\file_1", null);
        store(NOON, LogLevel.INFO, "C:/temp/file-1", null);

        assertThat(messages("text", "failed")).containsExactly("Payment of 100% FAILED");
        // These mean something special to LIKE, but not to the user.
        assertThat(messages("text", "100%")).containsExactly("Payment of 100% FAILED");
        assertThat(messages("text", "file_1")).containsExactly("C:\\temp\\file_1");
        assertThat(messages("text", "p\\f")).containsExactly("C:\\temp\\file_1");
        assertThat(messages("text", "' OR 1=1 --")).isEmpty();
        assertThat(messages("text", "a\u0000b")).isEmpty();
    }

    @Test
    void combinesFilters() {
        store(NOON, LogLevel.ERROR, "Payment failed", "trace-a");
        store(NOON, LogLevel.ERROR, "Payment failed", "trace-b");
        store(NOON, LogLevel.INFO, "Payment failed", "trace-a");
        store(NOON, LogLevel.ERROR, "Delivery failed", "trace-a");
        store(NOON.minusSeconds(60), LogLevel.ERROR, "Payment failed", "trace-a");

        assertThat(search("level", "ERROR", "text", "payment", "traceId", "trace-a", "from", NOON.toString()).events())
                .hasSize(1);
    }

    @Test
    void pagesThroughEventsWithTheSameTimeWithoutGapsOrRepeats() {
        List<UUID> all = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            all.add(store(NOON.plusSeconds(i / 20), LogLevel.INFO, "Hello", null));
        }

        List<LogEvent> found = new ArrayList<>();
        SearchController.LogPage page = search("limit", "10");
        found.addAll(page.events());
        // Neither new events nor deleted ones disturb the pages that follow.
        store(NOON.plusSeconds(60), LogLevel.INFO, "New", null);
        jdbc.sql("DELETE FROM log_events WHERE id = ?").param(page.events().getLast().id()).update();
        while (page.nextCursor() != null) {
            page = search("limit", "10", "cursor", page.nextCursor());
            found.addAll(page.events());
        }

        assertThat(found).extracting(LogEvent::id).containsExactlyInAnyOrderElementsOf(all);
        assertThat(found).extracting(LogEvent::timestamp).isSortedAccordingTo((a, b) -> b.compareTo(a));
    }

    @Test
    void aFullLastPageHasNoNextPage() {
        store(NOON, LogLevel.INFO, "1", null);
        store(NOON, LogLevel.INFO, "2", null);

        assertThat(search("limit", "2").nextCursor()).isNull();
    }

    @Test
    void showsATraceOldestFirstAcrossServices() {
        String traceId = "trace " + UUID.randomUUID();
        store("payments", NOON.plusSeconds(1), LogLevel.INFO, "second", traceId);
        store("orders", NOON, LogLevel.INFO, "first", traceId);
        store("orders", NOON.plusSeconds(2), LogLevel.ERROR, "third", traceId);

        MvcTestResult result = mvc.get().uri("/traces/{id}", traceId).exchange();

        assertThat(result).hasStatus(200).bodyJson().extractingPath("$.events[*].message").asArray()
                .containsExactly("first", "second", "third");
        assertThat(result).bodyJson().extractingPath("$.truncated").isEqualTo(false);
        assertThat(mvc.get().uri("/traces/{id}", "unknown")).hasStatus(404);
    }

    @Test
    void marksATraceThatIsTooLongToShow() {
        String traceId = UUID.randomUUID().toString();
        jdbc.sql("""
                INSERT INTO log_events (id, logged_at, level, service, instance, message, trace_id)
                SELECT gen_random_uuid(), now(), 'INFO', ?, 'instance-1', 'Hello', ? FROM generate_series(1, 1001)
                """).params(service, traceId).update();

        MvcTestResult result = mvc.get().uri("/traces/{id}", traceId).exchange();

        assertThat(result).bodyJson().extractingPath("$.truncated").isEqualTo(true);
        assertThat(result).bodyJson().extractingPath("$.events.length()").isEqualTo(1000);
    }

    @Test
    void refusesInvalidParameters() {
        String tooLate = new Cursor(Instant.MAX, UUID.randomUUID()).toString();
        for (String[] parameter : new String[][] {{"level", "LOUD"}, {"from", "yesterday"},
                {"from", "+1000000000-12-31T00:00:00Z"}, {"to", "1969-01-01T00:00:00Z"}, {"limit", "0"},
                {"limit", "201"}, {"limit", "many"}, {"cursor", "%%%"}, {"cursor", "abcd"}, {"cursor", tooLate}}) {
            assertThat(mvc.get().uri("/logs").param(parameter[0], parameter[1]))
                    .as(String.join("=", parameter)).hasStatus(400);
        }
        assertThat(mvc.get().uri("/logs").param("from", "2026-01-02T00:00:00Z").param("to", "2026-01-01T00:00:00Z"))
                .hasStatus(400);
    }

    private UUID store(Instant timestamp, LogLevel level, String message, String traceId) {
        return store(service, timestamp, level, message, traceId);
    }

    private UUID store(String service, Instant timestamp, LogLevel level, String message, String traceId) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO log_events (id, logged_at, level, service, instance, message, trace_id)
                VALUES (?, ?, ?, ?, 'instance-1', ?, ?)
                """).params(id, timestamp.atOffset(ZoneOffset.UTC), level.name(), service, message, traceId).update();
        return id;
    }

    private List<String> messages(String... parameters) {
        return search(parameters).events().stream().map(LogEvent::message).toList();
    }

    // Parameters are names and values in turn.
    private SearchController.LogPage search(String... parameters) {
        var request = mvc.get().uri("/logs").param("service", service);
        for (int i = 0; i < parameters.length; i += 2) {
            request = request.param(parameters[i], parameters[i + 1]);
        }
        MvcTestResult result = request.exchange();
        assertThat(result).hasStatus(200);
        return json.readValue(result.getResponse().getContentAsByteArray(), SearchController.LogPage.class);
    }

}
