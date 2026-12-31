package org.example.distributedlogger.server.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import org.example.distributedlogger.server.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class StorageTests {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, byte[]> template;

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private JsonMapper json;

    @Autowired
    private KafkaContainer kafka;

    // Each test only looks at the events of its own service.
    private final String service = "service-" + UUID.randomUUID();

    @Test
    void storesEveryField() {
        LogEvent event = new LogEvent(UUID.randomUUID(), Instant.parse("2026-01-01T00:00:00.123456Z"), LogLevel.ERROR,
                service, "instance-1", "Payment failed: 5 €, 😀", "trace-1", "Exception\n\tat here",
                Map.of("order", "42"));

        send(event);
        awaitRows(1);

        Map<String, Object> row = jdbc.sql("""
                SELECT id, level, instance, message, trace_id, stack_trace, attributes ->> 'order' AS order_id
                FROM log_events WHERE service = ?""").param(service).query().singleRow();
        assertThat(row).containsOnly(
                Map.entry("id", event.id()), Map.entry("level", "ERROR"), Map.entry("instance", "instance-1"),
                Map.entry("message", "Payment failed: 5 €, 😀"), Map.entry("trace_id", "trace-1"),
                Map.entry("stack_trace", "Exception\n\tat here"), Map.entry("order_id", "42"));
        assertThat(jdbc.sql("SELECT logged_at FROM log_events WHERE service = ?").param(service)
                .query(OffsetDateTime.class).single().toInstant()).isEqualTo(event.timestamp());
    }

    @Test
    void storesAnEventOnceHoweverOftenItArrives() {
        List<LogEvent> events = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            events.add(event(UUID.randomUUID(), "Hello " + i));
        }

        for (int i = 0; i < 3; i++) {
            events.forEach(this::send);
        }
        awaitEverythingRead();

        assertThat(rows()).isEqualTo(500);
    }

    @Test
    void setsAsideWhatCannotBeStored() {
        List<String> bad = List.of(
                "not json " + service,
                "{\"message\": \"Nothing else, %s\"}".formatted(service),
                "{\"id\": \"%s\", \"level\": \"LOUD\"}".formatted(UUID.randomUUID()),
                // Too late for PostgreSQL, and too late even for Java to convert it.
                json.writeValueAsString(at(Instant.parse("+300000-01-01T00:00:00Z"))),
                json.writeValueAsString(at(Instant.MAX)));

        send(event(UUID.randomUUID(), "Before"));
        bad.forEach(this::send);
        send(event(UUID.randomUUID(), "After"));
        awaitEverythingRead();

        assertThat(rows()).isEqualTo(2);
        List<ConsumerRecord<byte[], byte[]>> letters = deadLetters();
        assertThat(letters).extracting(letter -> new String(letter.value(), StandardCharsets.UTF_8)).containsAll(bad);
        assertThat(letters).allSatisfy(letter -> {
            assertThat(letter.headers().lastHeader("source").value()).asString().startsWith("log-events-");
            assertThat(letter.headers().lastHeader("reason").value()).isNotEmpty();
        });
    }

    @Test
    void replacesTextThatPostgresCannotStore() {
        Map<String, String> attributes = new HashMap<>();
        attributes.put("na\u0000me", "val\ud83due");
        attributes.put("nothing", null);

        send(new LogEvent(UUID.randomUUID(), Instant.now(), LogLevel.INFO, service, "instance-1",
                "a\u0000b \ud83d cut, whole 😀", null, null, attributes));
        awaitRows(1);

        assertThat(jdbc.sql("SELECT message FROM log_events WHERE service = ?").param(service)
                .query(String.class).single()).isEqualTo("a\uFFFDb \uFFFD cut, whole 😀");
        assertThat(jdbc.sql("SELECT attributes ->> ? FROM log_events WHERE service = ?")
                .params("na\uFFFDme", service).query(String.class).single()).isEqualTo("val\uFFFDue");
    }

    @Test
    void keepsTryingUntilTheDatabaseWorksAgain() throws InterruptedException {
        jdbc.sql("ALTER TABLE log_events RENAME TO log_events_away").update();
        try {
            for (int i = 0; i < 100; i++) {
                send(event(UUID.randomUUID(), "Hello " + i));
            }
            // Long enough for several failed attempts.
            Thread.sleep(4000);
        } finally {
            jdbc.sql("ALTER TABLE log_events_away RENAME TO log_events").update();
        }

        awaitRows(100);
    }

    private LogEvent at(Instant timestamp) {
        return new LogEvent(UUID.randomUUID(), timestamp, LogLevel.INFO, service, "instance-1", "Hello", null, null,
                null);
    }

    private LogEvent event(UUID id, String message) {
        return new LogEvent(id, Instant.now(), LogLevel.INFO, service, "instance-1", message, null, null, null);
    }

    private void send(LogEvent event) {
        // Not as a string, because turning that into bytes would replace half an emoji by a question mark.
        template.send("log-events", json.writeValueAsBytes(event));
    }

    private void send(String value) {
        template.send("log-events", value.getBytes(StandardCharsets.UTF_8));
    }

    private int rows() {
        return jdbc.sql("SELECT count(*) FROM log_events WHERE service = ?").param(service)
                .query(Integer.class).single();
    }

    private void awaitRows(int expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(rows()).isEqualTo(expected));
    }

    // Waits until the consumers have committed everything that is in the topic.
    private void awaitEverythingRead() {
        template.flush();
        try (KafkaConsumer<byte[], byte[]> consumer = consumer("log-storage")) {
            List<TopicPartition> partitions = consumer.partitionsFor("log-events").stream()
                    .map(partition -> new TopicPartition(partition.topic(), partition.partition())).toList();
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                var committed = consumer.committed(Map.copyOf(ends).keySet());
                assertThat(ends).allSatisfy((partition, end) -> assertThat(
                        committed.get(partition) == null ? 0 : committed.get(partition).offset()).isEqualTo(end));
            });
        }
    }

    private List<ConsumerRecord<byte[], byte[]>> deadLetters() {
        TopicPartition partition = new TopicPartition("log-events-dlt", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = consumer("test")) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            List<ConsumerRecord<byte[], byte[]>> letters = new ArrayList<>();
            while (consumer.position(partition) < end) {
                consumer.poll(Duration.ofMillis(200)).forEach(letters::add);
            }
            return letters;
        }
    }

    // Only reads offsets or an assigned partition, so it never takes work from the real consumers.
    private KafkaConsumer<byte[], byte[]> consumer(String group) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", kafka.getBootstrapServers(), "group.id", group,
                "enable.auto.commit", "false"), new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

}
