package org.example.distributedlogger.server;

import static org.assertj.core.api.Assertions.assertThat;

import org.example.distributedlogger.common.LogLevel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;

@SpringBootTest
@AutoConfigureMockMvc // Not used here, but lets all tests share one context and its containers.
@Import(TestcontainersConfiguration.class)
class DistributedLoggerApplicationTests {

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Autowired
    private JdbcClient jdbc;

    @Test
    void createsTheTopic() {
        assertThat(kafkaAdmin.describeTopics("log-events").get("log-events").partitions()).hasSize(3);
    }

    // Fails if a level is added to the enum but not to the table.
    @ParameterizedTest
    @EnumSource(LogLevel.class)
    void theTableAcceptsEveryLevel(LogLevel level) {
        int rows = jdbc.sql("""
                INSERT INTO log_events (id, logged_at, level, service, instance, message)
                VALUES (gen_random_uuid(), now(), ?, 'orders', 'orders-1', 'Hello')
                """).param(level.name()).update();

        assertThat(rows).isEqualTo(1);
    }

}
