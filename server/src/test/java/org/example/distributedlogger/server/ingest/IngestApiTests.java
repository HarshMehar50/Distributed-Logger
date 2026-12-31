package org.example.distributedlogger.server.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class IngestApiTests {

    @Autowired
    private MockMvcTester mvc;

    @Autowired
    private JsonMapper json;

    @Autowired
    private KafkaContainer kafka;

    @Test
    void anAcceptedBatchIsInKafka() {
        List<LogEvent> events = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            events.add(new LogEvent(UUID.randomUUID(), Instant.parse("2026-01-01T00:00:00.123456Z"), LogLevel.ERROR,
                    "orders", "orders-1", "Zahlung fehlgeschlagen: 5 €, 😀 " + i, "trace-1", "Exception\n\tat here",
                    Map.of("order", "42")));
        }

        MvcTestResult result = post(json.writeValueAsString(Map.of("events", events)));

        assertThat(result).hasStatus(202).bodyJson().extractingPath("$.accepted").isEqualTo(100);
        assertThat(eventsInKafka()).containsAll(events);
    }

    @Test
    void oneInvalidEventRefusesTheWholeBatch() {
        UUID valid = UUID.randomUUID();

        MvcTestResult result = post("""
                {"events": [%s, {"id": "%s"}]}""".formatted(event(valid, "INFO", ""), UUID.randomUUID()));

        assertThat(result).hasStatus(400).bodyJson().extractingPath("$.errors").asArray()
                .contains("events[1].message: is required");
        assertThat(eventsInKafka()).extracting(LogEvent::id).doesNotContain(valid);
    }

    @Test
    void namesTheFieldThatCannotBeRead() {
        assertThat(post(batch(event(UUID.randomUUID(), "LOUD", "")))).hasStatus(400)
                .bodyText().contains("events[0].level");
        assertThat(post(batch(event(UUID.randomUUID(), "INFO", ", \"trace_id\": \"1\"")))).hasStatus(400)
                .bodyText().contains("events[0].trace_id");
    }

    @Test
    void refusesWhatIsNotABatch() {
        for (String body : List.of("", "null", "[]", "{}", "{\"events\": []}", "{\"events\": [null]}", "{\"events\": [")) {
            assertThat(post(body)).as(body).hasStatus(400);
        }
    }

    // Such as a message that was cut in the middle of an emoji. It must not cost the rest of the batch.
    @Test
    void acceptsHalfAnEmoji() {
        UUID id = UUID.randomUUID();

        assertThat(post(batch(event(id, "INFO", ", \"traceId\": \"\\ud83d\"")))).hasStatus(202);

        assertThat(eventsInKafka()).filteredOn(event -> event.id().equals(id))
                .extracting(LogEvent::traceId).containsExactly("\ud83d");
    }

    @Test
    void refusesABodyThatIsTooLarge() {
        assertThat(post(" ".repeat(5 * 1024 * 1024 + 1))).hasStatus(413);
    }

    @Test
    void refusesABodyOfUnknownSize() {
        assertThat(mvc.post().uri("/logs").contentType(MediaType.APPLICATION_JSON)).hasStatus(411);
    }

    private MvcTestResult post(String body) {
        return mvc.post().uri("/logs").contentType(MediaType.APPLICATION_JSON).content(body).exchange();
    }

    private static String batch(String event) {
        return "{\"events\": [" + event + "]}";
    }

    private static String event(UUID id, String level, String extra) {
        return """
                {"id": "%s", "timestamp": "2026-01-01T00:00:00Z", "level": "%s", "service": "orders",
                 "instance": "orders-1", "message": "Hello"%s}""".formatted(id, level, extra);
    }

    // Everything in the topic right now.
    private List<LogEvent> eventsInKafka() {
        Map<String, Object> config = Map.of("bootstrap.servers", kafka.getBootstrapServers());
        try (KafkaConsumer<byte[], byte[]> consumer =
                new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor("log-events").stream()
                    .map(partition -> new TopicPartition(partition.topic(), partition.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            List<LogEvent> events = new ArrayList<>();
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
                for (ConsumerRecord<byte[], byte[]> message : consumer.poll(Duration.ofMillis(200))) {
                    events.add(json.readValue(message.value(), LogEvent.class));
                }
            }
            return events;
        }
    }

}
