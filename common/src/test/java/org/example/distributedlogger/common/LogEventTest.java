package org.example.distributedlogger.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class LogEventTest {

    @Test
    void missingAttributesBecomeEmpty() {
        assertThat(event(null).attributes()).isEmpty();
    }

    @Test
    void laterChangesToTheMapDoNotReachTheEvent() {
        Map<String, String> attributes = new HashMap<>();
        attributes.put("user", null);
        LogEvent event = event(attributes);

        attributes.put("order", "42");

        assertThat(event.attributes()).containsOnlyKeys("user");
    }

    private static LogEvent event(Map<String, String> attributes) {
        return new LogEvent(UUID.randomUUID(), Instant.now(), LogLevel.INFO, "orders", "orders-1", "Hello",
                null, null, attributes);
    }

}
