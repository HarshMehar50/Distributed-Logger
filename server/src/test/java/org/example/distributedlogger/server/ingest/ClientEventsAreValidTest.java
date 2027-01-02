package org.example.distributedlogger.server.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.example.distributedlogger.client.DistributedLoggerAppender;
import org.example.distributedlogger.common.LogEvent;
import org.junit.jupiter.api.Test;
import org.slf4j.helpers.BasicMDCAdapter;
import org.slf4j.spi.LoggingEventBuilder;
import tools.jackson.databind.json.JsonMapper;

// The client gives up on batches that the server calls invalid, so it must never send one.
class ClientEventsAreValidTest {

    private final List<LogEvent> received = Collections.synchronizedList(new ArrayList<>());

    @Test
    void whateverIsLoggedIsValid() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/logs", exchange -> {
            received.addAll(new JsonMapper().readValue(exchange.getRequestBody().readAllBytes(),
                    IngestController.Batch.class).events());
            exchange.sendResponseHeaders(202, -1);
            exchange.close();
        });
        server.start();
        try {
            logStrangeThings("http://localhost:" + server.getAddress().getPort());
        } finally {
            server.stop(0);
        }

        assertThat(received).hasSize(5);
        assertThat(new LogEventValidator(1000, Clock.systemUTC()).validate(received)).isEmpty();
    }

    private static void logStrangeThings(String url) {
        LoggerContext context = new LoggerContext();
        context.setMDCAdapter(new BasicMDCAdapter());
        DistributedLoggerAppender appender = new DistributedLoggerAppender();
        appender.setContext(context);
        appender.setUrl(url);
        appender.setService("s".repeat(1000));
        appender.setInstance("i".repeat(1000));
        appender.start();
        Logger log = context.getLogger("l".repeat(5000));
        log.setLevel(Level.ALL);
        log.addAppender(appender);

        log.info(null);
        log.trace("");
        log.error("m".repeat(100_000), new IllegalStateException("e".repeat(100_000)));
        context.getMDCAdapter().put("traceId", "t".repeat(1000));
        context.getMDCAdapter().put(" ", "blank name");
        context.getMDCAdapter().put("half an emoji", "\ud83d and \u0000");
        log.info("With context");
        LoggingEventBuilder many = log.atInfo();
        for (int i = 0; i < 200; i++) {
            many = many.addKeyValue("key" + i, i % 2 == 0 ? null : "v".repeat(5000));
        }
        many.log("With many values");
        appender.stop();
    }

}
