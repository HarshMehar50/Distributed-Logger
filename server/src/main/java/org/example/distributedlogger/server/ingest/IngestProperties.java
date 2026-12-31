package org.example.distributedlogger.server.ingest;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

@ConfigurationProperties("logger.ingest")
record IngestProperties(
        @DefaultValue("1000") int maxEvents,
        @DefaultValue("5MB") DataSize maxBodySize) {

    IngestProperties {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("logger.ingest.max-events must be at least 1");
        }
        if (maxBodySize.toBytes() < 1) {
            throw new IllegalArgumentException("logger.ingest.max-body-size must be at least 1B");
        }
    }

}
